//! What the client reports, as Python objects.

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyTuple};
use trevrpc::{Metadata, Status};

pub fn metadata<'py>(py: Python<'py>, metadata: &Metadata) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    for (key, value) in metadata {
        dict.set_item(key, PyBytes::new(py, value))?;
    }
    Ok(dict)
}

/// A status as `(code, message, metadata, [(type, value)])`.
pub fn status<'py>(py: Python<'py>, status: &Status) -> PyResult<Bound<'py, PyTuple>> {
    let details = PyList::empty(py);
    for detail in status.details() {
        details.append((detail.type_name(), PyBytes::new(py, detail.value())))?;
    }
    (
        status.code().as_u32(),
        status.message(),
        metadata(py, status.metadata())?,
        details,
    )
        .into_pyobject(py)
}
