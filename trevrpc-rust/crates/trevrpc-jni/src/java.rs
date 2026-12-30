//! Calls into Kotlin, and what crosses over to it.

use std::ptr::null_mut;
use std::sync::OnceLock;

use bytes::Bytes;
use jni::errors::jni_error_code_to_result;
use jni::objects::{Global, JByteArray, JMethodID, JObject, JObjectArray, JString};
use jni::signature::{Primitive, ReturnType};
use jni::sys::{jobject, jvalue};
use jni::{Env, JavaVM, jni_sig, jni_str};
use trevrpc::{Metadata, ResponseEnvelope, Status};

struct Methods {
    /// `UnaryCallback.done(body, headers, trailers, status)`.
    done: JMethodID,
    /// `SignalCallback.wake()`.
    wake: JMethodID,
    /// `DoneCallback.done(status)`.
    finished: JMethodID,
    /// `ServerVerifier.verify(chain, host)`, which returns why not.
    verify: JMethodID,
}

static METHODS: OnceLock<Methods> = OnceLock::new();

/// Looks up the callbacks, on a thread that Kotlin called from: a native thread would not find the
/// application's classes.
pub fn load(env: &mut Env<'_>) -> jni::errors::Result<()> {
    let methods = Methods {
        done: {
            let class = env.find_class(jni_str!("zip/trev/trevrpc/UnaryCallback"))?;
            env.get_method_id(class, jni_str!("done"), jni_sig!("([B[[B[[B[[B)V"))?
        },
        wake: {
            let class = env.find_class(jni_str!("zip/trev/trevrpc/SignalCallback"))?;
            env.get_method_id(class, jni_str!("wake"), jni_sig!("()V"))?
        },
        finished: {
            let class = env.find_class(jni_str!("zip/trev/trevrpc/DoneCallback"))?;
            env.get_method_id(class, jni_str!("done"), jni_sig!("([[B)V"))?
        },
        verify: {
            let class = env.find_class(jni_str!("zip/trev/trevrpc/ServerVerifier"))?;
            env.get_method_id(
                class,
                jni_str!("verify"),
                jni_sig!("([[BLjava/lang/String;)Ljava/lang/String;"),
            )?
        },
    };
    let _ = METHODS.set(methods);
    Ok(())
}

/// Detaches a thread that [`attach`] attached, as the thread ends. Android ends the process of one that
/// is still attached then.
struct Attached;

impl Drop for Attached {
    fn drop(&mut self) {
        if let Ok(vm) = JavaVM::singleton() {
            let vm = vm.get_raw();
            // SAFETY: the JVM's functions stay valid. Nothing on this thread uses the JVM any more.
            unsafe { ((**vm).v1_4.DetachCurrentThread)(vm) };
        }
    }
}

thread_local! {
    static ATTACHED: Attached = const { Attached };
}

/// Attaches this thread to the JVM until it ends, unless it is attached.
///
/// It becomes a daemon, as the threads of the runtime never end, and the JVM waits for all others
/// before it exits. `jni` only attaches others, since a daemon can call into a JVM that is gone. That
/// is safe here: `HotSpot` stops a daemon at its next call once it exits, and says that the thread is
/// detached when it is gone. `System.exit` waits for no thread, daemon or not, and relies on the same.
fn attach(vm: &JavaVM) -> jni::errors::Result<()> {
    if vm.is_thread_attached()? {
        return Ok(());
    }
    let vm = vm.get_raw();
    let mut env = null_mut();
    // SAFETY: the JVM's functions stay valid, and it takes no arguments for null.
    let code = unsafe { ((**vm).v1_4.AttachCurrentThreadAsDaemon)(vm, &raw mut env, null_mut()) };
    jni_error_code_to_result(code)?;
    // The first access is what has it dropped at the end of the thread.
    ATTACHED.with(|_| ());
    Ok(())
}

/// Runs `call` with the JVM. The thread stays attached to it, so only its first call pays for that.
fn attached<T>(
    call: impl FnOnce(&mut Env<'_>, &Methods) -> jni::errors::Result<T>,
) -> jni::errors::Result<T> {
    let methods = METHODS
        .get()
        .ok_or(jni::errors::Error::UninitializedJavaVM)?;
    let vm = JavaVM::singleton()?;
    attach(&vm)?;
    vm.attach_current_thread(|env| {
        let result = call(env, methods);
        if result.is_err() && env.exception_check() {
            // Kotlin's callbacks do not throw, but the JVM can run out of memory.
            env.exception_describe();
            env.exception_clear();
        }
        result
    })
}

const VOID: ReturnType = ReturnType::Primitive(Primitive::Void);

/// Tells a `UnaryCallback` how its call ended.
pub fn done(callback: &Global<JObject<'static>>, result: Result<ResponseEnvelope<Bytes>, Status>) {
    let _ = attached(|env, methods| {
        let args = if let Ok(args) = unary_args(env, result) {
            args
        } else {
            // The JVM has no memory for the response. Whoever waits has to hear of that.
            env.exception_clear();
            let status = Status::resource_exhausted("the JVM has no memory for the response");
            unary_args(env, Err(status))?
        };
        // SAFETY: the method takes these four, and returns nothing.
        unsafe { env.call_method_unchecked(callback, methods.done, VOID, &args) }?;
        Ok(())
    });
}

/// The arguments of `UnaryCallback.done`.
fn unary_args(
    env: &mut Env<'_>,
    result: Result<ResponseEnvelope<Bytes>, Status>,
) -> jni::errors::Result<[jvalue; 4]> {
    let null = null_mut();
    let args = match result {
        Ok(response) => {
            let (body, headers, trailers) = response.into_parts();
            let body = env.byte_array_from_slice(&body)?.into_raw();
            [body, pairs(env, &headers)?, pairs(env, &trailers)?, null]
        }
        Err(error) => [null, null, null, status(env, &error)?.into_raw()],
    };
    Ok(args.map(|l| jvalue { l }))
}

pub fn wake(callback: &Global<JObject<'static>>) {
    let _ = attached(|env, methods| {
        // SAFETY: the method takes and returns nothing.
        unsafe { env.call_method_unchecked(callback, methods.wake, VOID, &[]) }?;
        Ok(())
    });
}

/// Tells a `DoneCallback` that something finished, or failed with `failure`.
pub fn finished(callback: &Global<JObject<'static>>, failure: Option<&Status>) {
    let _ = attached(|env, methods| {
        let failure = match failure {
            Some(failure) => status(env, failure)?.into_raw(),
            None => null_mut(),
        };
        // SAFETY: the method takes one object, and returns nothing.
        unsafe {
            env.call_method_unchecked(callback, methods.finished, VOID, &[jvalue { l: failure }])
        }?;
        Ok(())
    });
}

/// Asks Kotlin whether the platform trusts `chain`, and returns why not.
pub fn verify(
    verifier: &Global<JObject<'static>>,
    chain: &[&[u8]],
    host: &str,
) -> jni::errors::Result<Option<String>> {
    attached(|env, methods| {
        let chain = arrays(env, chain.iter().copied())?;
        let host = env.new_string(host)?;
        let args = [jvalue { l: chain.as_raw() }, jvalue { l: host.as_raw() }];
        // SAFETY: the method takes these two, and returns a string or null.
        let problem = unsafe {
            env.call_method_unchecked(verifier, methods.verify, ReturnType::Object, &args)
        }?
        .l()?;
        if problem.is_null() {
            return Ok(None);
        }
        let problem = env.cast_local::<JString>(problem)?;
        problem.try_to_string(env).map(Some)
    })
}

/// A `byte[][]` of `items`.
pub fn arrays<'local, 'a>(
    env: &mut Env<'local>,
    items: impl ExactSizeIterator<Item = &'a [u8]>,
) -> jni::errors::Result<JObjectArray<'local, JByteArray<'local>>> {
    let array = JObjectArray::<JByteArray>::new(env, items.len(), JByteArray::null())?;
    for (index, item) in items.enumerate() {
        let item = env.byte_array_from_slice(item)?;
        array.set_element(env, index, &item)?;
        env.delete_local_ref(item);
    }
    Ok(array)
}

/// Metadata as keys and values in turn.
pub fn entries<'local>(
    env: &mut Env<'local>,
    metadata: &Metadata,
) -> jni::errors::Result<JObjectArray<'local, JByteArray<'local>>> {
    let mut items: Vec<&[u8]> = Vec::new();
    for (key, value) in metadata {
        items.push(key.as_bytes());
        items.push(value);
    }
    arrays(env, items.into_iter())
}

/// As [`entries`], or null when there are none.
fn pairs(env: &mut Env<'_>, metadata: &Metadata) -> jni::errors::Result<jobject> {
    if metadata.is_empty() {
        return Ok(null_mut());
    }
    entries(env, metadata).map(JObjectArray::into_raw)
}

/// A status as its code and number of metadata entries, both 32-bit and big-endian, its message,
/// the metadata's keys and values in turn, and the types and values of its details in turn.
pub fn status<'local>(
    env: &mut Env<'local>,
    status: &Status,
) -> jni::errors::Result<JObjectArray<'local, JByteArray<'local>>> {
    let entries = u32::try_from(status.metadata().len()).unwrap_or(u32::MAX);
    let mut head = [0; 8];
    let (code, count) = head.split_at_mut(4);
    code.copy_from_slice(&status.code().as_u32().to_be_bytes());
    count.copy_from_slice(&entries.to_be_bytes());
    let mut items: Vec<&[u8]> = vec![&head, status.message().as_bytes()];
    for (key, value) in status.metadata() {
        items.push(key.as_bytes());
        items.push(value);
    }
    for detail in status.details() {
        items.push(detail.type_name().as_bytes());
        items.push(detail.value());
    }
    arrays(env, items.into_iter())
}

/// The arrays in a `byte[][]`; null has none.
pub fn items(
    env: &mut Env<'_>,
    array: &JObjectArray<'_, JByteArray<'_>>,
) -> jni::errors::Result<Vec<Vec<u8>>> {
    if array.is_null() {
        return Ok(Vec::new());
    }
    let mut items = Vec::new();
    for index in 0..array.len(env)? {
        let item = array.get_element(env, index)?;
        items.push(env.convert_byte_array(&item)?);
        env.delete_local_ref(item);
    }
    Ok(items)
}

/// The metadata of keys and values in turn, which Kotlin has checked.
pub fn metadata(
    env: &mut Env<'_>,
    pairs: &JObjectArray<'_, JByteArray<'_>>,
) -> jni::errors::Result<Metadata> {
    let mut metadata = Metadata::new();
    let mut items = items(env, pairs)?.into_iter();
    while let (Some(key), Some(value)) = (items.next(), items.next()) {
        metadata.insert(String::from_utf8_lossy(&key).into_owned(), value);
    }
    Ok(metadata)
}
