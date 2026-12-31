//! Which TLS sessions of clients with certificates a server resumes.
//!
//! rustls verifies a client's certificate in full handshakes only. It keeps the certificates with the
//! session, and takes them from there without another look when the client resumes it, so a client
//! could go on resuming sessions after its certificate has expired or was revoked. [`check_clients`]
//! has it miss such a session instead, as if it had never been stored: the client gets a full
//! handshake, in which its certificate is verified, and none of its 0-RTT data is accepted.
//!
//! The dates of the certificates are checked for every server. Whether they were revoked only the
//! server's verifier knows, which rustls keeps to itself, so the application has to hand it over too
//! (see [`crate::ServerTlsConfig`]).
//!
//! rustls hands its session store and its ticketer nothing but the encoded session, whose format it
//! documents nowhere, and has no other place to tell whose session it is before it resumes it. So this
//! reads that format, and refuses a session that is not exactly in the one it knows. With a rustls that
//! changed it, servers resume no sessions, which costs their clients a round trip, rather than sessions
//! with certificates that nobody checked. The tests below fail then.

use std::fmt::Debug;
use std::ptr;
use std::sync::{Arc, Mutex, Once, Weak};
use std::time::Duration;

use quinn::rustls::pki_types::{CertificateDer, UnixTime};
use quinn::rustls::server::danger::ClientCertVerifier;
use quinn::rustls::server::{ProducesTickets, StoresServerSessions};
use quinn::rustls::time_provider::TimeProvider;
use quinn::rustls::{Error, ServerConfig};

use crate::sync::MutexExt as _;

/// The tags of DER values.
const BIT_STRING: u8 = 0x03;
const SEQUENCE: u8 = 0x30;

/// Has a server with this configuration resume a session of a client with a certificate only while
/// every certificate that the client sent is valid, by the configuration's clock, and `verifier`, if
/// there is one, accepts them. A raw public key is always valid.
///
/// A store or a ticketer that already has these checks, from another configuration, gets the clock and
/// the verifier of this one in place of its own. It keeps its verifier if this one has none.
pub fn check_clients(tls: &mut ServerConfig, verifier: Option<&Arc<dyn ClientCertVerifier>>) {
    static STORES: Wrappers<dyn StoresServerSessions> = Wrappers::new();
    static TICKETERS: Wrappers<dyn ProducesTickets> = Wrappers::new();

    tls.session_storage = STORES.wrap(&tls.session_storage, &tls.time_provider, verifier);
    tls.ticketer = TICKETERS.wrap(&tls.ticketer, &tls.time_provider, verifier);
}

/// The [`Checked`] in use. An application that keeps the sessions of one configuration for the next may
/// hand one back, and a `dyn StoresServerSessions` doesn't say that it is one. Wrapping it once more
/// would keep the last verifier, whose lists are out of date, and add another with each update.
struct Wrappers<S: ?Sized>(Mutex<Vec<Weak<Checked<S>>>>);

impl<S: ?Sized> Wrappers<S> {
    const fn new() -> Self {
        Self(Mutex::new(Vec::new()))
    }

    fn wrap(
        &self,
        sessions: &Arc<S>,
        clock: &Arc<dyn TimeProvider>,
        verifier: Option<&Arc<dyn ClientCertVerifier>>,
    ) -> Arc<Checked<S>> {
        let mut wrappers = self.0.lock_unpoisoned();
        wrappers.retain(|wrapper| wrapper.strong_count() > 0);
        let wrapped = wrappers
            .iter()
            .find(|wrapper| ptr::addr_eq(wrapper.as_ptr(), Arc::as_ptr(sessions)))
            .and_then(Weak::upgrade);
        let (sessions, last) = wrapped.as_ref().map_or((sessions, None), |wrapped| {
            (&wrapped.sessions, wrapped.verifier.as_ref())
        });
        let checked = Arc::new(Checked {
            sessions: Arc::clone(sessions),
            clock: Arc::clone(clock),
            verifier: verifier.or(last).cloned(),
        });
        wrappers.push(Arc::downgrade(&checked));
        checked
    }
}

/// A session store or a ticketer that finds only the sessions that may be resumed.
#[derive(Debug)]
struct Checked<S: ?Sized> {
    sessions: Arc<S>,
    clock: Arc<dyn TimeProvider>,
    verifier: Option<Arc<dyn ClientCertVerifier>>,
}

impl<S: ?Sized> Checked<S> {
    fn may_resume(&self, session: &[u8]) -> bool {
        let Some(certificates) = client_certificates(session) else {
            static WARNED: Once = Once::new();
            WARNED.call_once(|| {
                tracing::warn!("TLS sessions are not resumed: unknown session format of rustls");
            });
            return false;
        };
        self.check(&certificates)
            .inspect_err(|error| tracing::debug!(%error, "TLS session not resumed"))
            .is_ok()
    }

    /// Fails unless a full handshake would let in a client with these certificates.
    fn check(&self, certificates: &[&[u8]]) -> Result<(), Error> {
        let Some((&end_entity, intermediates)) = certificates.split_first() else {
            return match &self.verifier {
                Some(verifier)
                    if verifier.offer_client_auth() && verifier.client_auth_mandatory() =>
                {
                    Err(Error::NoCertificatesPresented)
                }
                _ => Ok(()),
            };
        };
        let now = || {
            self.clock
                .current_time()
                .ok_or(Error::FailedToGetCurrentTime)
        };
        // A public key has no dates, and a client that has one sends nothing else.
        if !(intermediates.is_empty() && is_public_key(end_entity)) {
            let now = now()?;
            let valid = |certificate: &&[u8]| {
                validity(certificate)
                    .is_some_and(|(not_before, not_after)| not_before <= now && now <= not_after)
            };
            if !certificates.iter().all(valid) {
                return Err(Error::General(
                    "a client certificate is not valid now".to_owned(),
                ));
            }
        }
        let Some(verifier) = &self.verifier else {
            return Ok(());
        };
        // It asks clients for no certificates any more, and rustls's own panics when it is given one.
        if !verifier.offer_client_auth() {
            return Err(Error::General(
                "the server has stopped asking for client certificates".to_owned(),
            ));
        }
        let intermediates: Vec<_> = intermediates
            .iter()
            .map(|&certificate| CertificateDer::from(certificate))
            .collect();
        verifier
            .verify_client_cert(&CertificateDer::from(end_entity), &intermediates, now()?)
            .map(|_| ())
    }
}

impl StoresServerSessions for Checked<dyn StoresServerSessions> {
    fn put(&self, key: Vec<u8>, value: Vec<u8>) -> bool {
        self.sessions.put(key, value)
    }

    fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.sessions
            .get(key)
            .filter(|session| self.may_resume(session))
    }

    fn take(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.sessions
            .take(key)
            .filter(|session| self.may_resume(session))
    }

    fn can_cache(&self) -> bool {
        self.sessions.can_cache()
    }
}

impl ProducesTickets for Checked<dyn ProducesTickets> {
    fn enabled(&self) -> bool {
        self.sessions.enabled()
    }

    fn lifetime(&self) -> u32 {
        self.sessions.lifetime()
    }

    fn encrypt(&self, plain: &[u8]) -> Option<Vec<u8>> {
        self.sessions.encrypt(plain)
    }

    fn decrypt(&self, cipher: &[u8]) -> Option<Vec<u8>> {
        self.sessions
            .decrypt(cipher)
            .filter(|session| self.may_resume(session))
    }
}

/// The certificates in a session as rustls encodes it (`ServerSessionValue` in its
/// `msgs/persist.rs`), none for a client without one. `None` if it is in any other format.
fn client_certificates(mut session: &[u8]) -> Option<Vec<&[u8]>> {
    let input = &mut session;
    if flag(input)? {
        let _server_name = vector(input, 1)?;
    }
    let version = take(input, 2)?;
    if !matches!(version, [3, 3 | 4]) {
        return None;
    }
    let _cipher_suite = take(input, 2)?;
    let _secret = vector(input, 1)?;
    let _extended_master_secret = flag(input)?;
    let mut certificates = Vec::new();
    if flag(input)? {
        let mut chain = vector(input, 3)?;
        while !chain.is_empty() {
            certificates.push(vector(&mut chain, 3)?);
        }
        // Without a certificate, there is no chain.
        certificates.first()?;
    }
    if flag(input)? {
        let _alpn = vector(input, 1)?;
    }
    let _application_data = vector(input, 2)?;
    let _creation_time = take(input, 8)?;
    let _age_obfuscation_offset = take(input, 4)?;
    input.is_empty().then_some(certificates)
}

/// Whether this is the public key (`SubjectPublicKeyInfo`, RFC 5280, Section 4.1) that a client has in
/// place of a certificate if the server's verifier wants raw public keys (RFC 7250).
fn is_public_key(mut certificate: &[u8]) -> bool {
    let mut read = || {
        let input = &mut certificate;
        let fields = &mut der(input, SEQUENCE)?;
        let _algorithm = der(fields, SEQUENCE)?;
        let _key = der(fields, BIT_STRING)?;
        Some(fields.is_empty() && input.is_empty())
    };
    read().unwrap_or(false)
}

/// The first and the last time at which an X.509 certificate is valid, or `None` if it can't be read.
fn validity(mut certificate: &[u8]) -> Option<(UnixTime, UnixTime)> {
    const INTEGER: u8 = 0x02;
    const VERSION: u8 = 0xa0;

    let mut certificate = der(&mut certificate, SEQUENCE)?;
    let fields = &mut der(&mut certificate, SEQUENCE)?;
    if fields.first() == Some(&VERSION) {
        der(fields, VERSION)?;
    }
    let _serial_number = der(fields, INTEGER)?;
    let _signature_algorithm = der(fields, SEQUENCE)?;
    let _issuer = der(fields, SEQUENCE)?;
    let validity = &mut der(fields, SEQUENCE)?;
    Some((time(validity)?, time(validity)?))
}

/// Reads a time as certificates have it (RFC 5280, Section 4.1.2.5): in UTC, to the second.
fn time(input: &mut &[u8]) -> Option<UnixTime> {
    const UTC_TIME: u8 = 0x17;
    const GENERALIZED_TIME: u8 = 0x18;

    let text = if input.first() == Some(&UTC_TIME) {
        let text = der(input, UTC_TIME)?;
        let century = if *text.first()? < b'5' { b"20" } else { b"19" };
        [century, text].concat()
    } else {
        der(input, GENERALIZED_TIME)?.to_vec()
    };
    let digits = text.strip_suffix(b"Z")?;
    if digits.len() != 14 || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let digits: u64 = str::from_utf8(digits).ok()?.parse().ok()?;
    unix_time(digits)
}

/// The time that the 14 digits of `YYYYMMDDhhmmss` say.
#[expect(
    clippy::arithmetic_side_effects,
    reason = "numbers of at most four digits, and the year is not 0"
)]
fn unix_time(digits: u64) -> Option<UnixTime> {
    let (date, time) = (digits / 1_000_000, digits % 1_000_000);
    let (year, month, day) = (date / 10_000, date / 100 % 100, date % 100);
    let (hour, minute, second) = (time / 10_000, time / 100 % 100, time % 100);
    if year < 1970
        || !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return None;
    }
    // Counted from March, a leap day is the last of its year, and 153 days are in every five months.
    let (year, month) = if month > 2 {
        (year, month - 3)
    } else {
        (year - 1, month + 9)
    };
    let leap_days = year / 4 - year / 100 + year / 400;
    // From 1 March of year 0 to 1970.
    let epoch = 719_468;
    let days = 365 * year + leap_days + (153 * month + 2) / 5 + (day - 1) - epoch;
    let seconds = ((days * 24 + hour) * 60 + minute) * 60 + second;
    Some(UnixTime::since_unix_epoch(Duration::from_secs(seconds)))
}

/// Takes the contents of the DER value at the start of `input`, which has to be a `tag`.
fn der<'a>(input: &mut &'a [u8], tag: u8) -> Option<&'a [u8]> {
    if *take(input, 1)? != [tag] {
        return None;
    }
    let length = match *take(input, 1)?.first()? {
        length @ ..=0x7f => usize::from(length),
        // How many bytes the length has that follows.
        0x81 => number(input, 1)?,
        0x82 => number(input, 2)?,
        0x83 => number(input, 3)?,
        _ => return None,
    };
    take(input, length)
}

/// Takes what is prefixed with its length, a number of `size` bytes, as TLS has it.
fn vector<'a>(input: &mut &'a [u8], size: usize) -> Option<&'a [u8]> {
    let length = number(input, size)?;
    take(input, length)
}

/// Takes a number of `size` bytes, at most three.
fn number(input: &mut &[u8], size: usize) -> Option<usize> {
    Some(
        take(input, size)?
            .iter()
            .fold(0, |number, &byte| number << 8 | usize::from(byte)),
    )
}

fn flag(input: &mut &[u8]) -> Option<bool> {
    match take(input, 1)? {
        [0] => Some(false),
        [1] => Some(true),
        _ => None,
    }
}

fn take<'a>(input: &mut &'a [u8], length: usize) -> Option<&'a [u8]> {
    let (taken, rest) = input.split_at_checked(length)?;
    *input = rest;
    Some(taken)
}

#[cfg(test)]
mod tests;
