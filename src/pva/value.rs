//! `Type` and `Value`: the p4p-shaped view of a pvData structure.
//!
//! A `Value` is a handle onto one shared root (`FieldDesc` + `PvField` +
//! changed `BitSet`) plus a dotted prefix; indexing a sub-structure returns
//! another handle on the same root, so `v['alarm']['severity'] = 1` marks
//! the root's bit for `alarm.severity`, exactly as p4p's sub-Value views do.
//! Values nested inside unions, variants and structure arrays are not
//! path-addressable and come back as detached copies.
//!
//! Scalar arrays cross the boundary without copying: the numpy array is
//! built over the `PvArray<T>` the wire decoder produced, with a capsule
//! holding a clone of that array as the numpy array's base object
//! (`crate::value::shared_to_numpy`, shared with the CA path).

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard};

use epics_pva_rs::proto::BitSet;
use epics_pva_rs::pvdata::encode::default_value_for;
use epics_pva_rs::pvdata::render_value;
use epics_pva_rs::pvdata::{
    FieldDesc, PvArray, PvField, PvStructure, ScalarType, ScalarValue, TypedScalarArray, UnionItem,
    VariantValue,
};
use numpy::{Element, PyReadonlyArray1};
use pyo3::IntoPyObjectExt;
use pyo3::exceptions::{PyAttributeError, PyKeyError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyFloat, PyInt, PyList, PySet, PyString, PyTuple};

// ---------------------------------------------------------------------------
// Descriptor helpers
// ---------------------------------------------------------------------------

fn join(prefix: &str, key: &str) -> String {
    match (prefix.is_empty(), key.is_empty()) {
        (true, _) => key.to_string(),
        (_, true) => prefix.to_string(),
        _ => format!("{prefix}.{key}"),
    }
}

/// Descend `desc` through structure members only.
pub fn desc_at<'a>(desc: &'a FieldDesc, path: &str) -> Option<&'a FieldDesc> {
    let mut cur = desc;
    for seg in path.split('.').filter(|s| !s.is_empty()) {
        match cur {
            FieldDesc::Structure { fields, .. } => cur = &fields.iter().find(|(n, _)| n == seg)?.1,
            _ => return None,
        }
    }
    Some(cur)
}

pub fn field_at<'a>(field: &'a PvField, path: &str) -> Option<&'a PvField> {
    let mut cur = field;
    for seg in path.split('.').filter(|s| !s.is_empty()) {
        match cur {
            PvField::Structure(s) => cur = s.get_field(seg)?,
            _ => return None,
        }
    }
    Some(cur)
}

fn field_at_mut<'a>(field: &'a mut PvField, path: &str) -> Option<&'a mut PvField> {
    member_mut(field, path.split('.').filter(|s| !s.is_empty()))
}

/// The field reached from `field` by going down `names`.
fn member_mut<'a, 'n>(
    field: &'a mut PvField,
    names: impl IntoIterator<Item = &'n str>,
) -> Option<&'a mut PvField> {
    names.into_iter().try_fold(field, |cur, name| match cur {
        PvField::Structure(s) => s.get_field_mut(name),
        _ => None,
    })
}

/// `(name, child descriptor, bit index)` for each member of a structure
/// whose own bit is `bit`.
fn children(desc: &FieldDesc, bit: usize) -> Vec<(&str, &FieldDesc, usize)> {
    let FieldDesc::Structure { fields, .. } = desc else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(fields.len());
    let mut b = bit + 1;
    for (name, child) in fields {
        out.push((name.as_str(), child, b));
        b += child.total_bits();
    }
    out
}

/// Mark the leaves of each marked structure in its place, as pvxs marks what
/// it decodes: a structure's own bit would outlast an unmark of its members.
fn mark_leaves(desc: &FieldDesc, bit: usize, above: bool, marks: &mut BitSet) {
    if let FieldDesc::Structure { fields, .. } = desc {
        let whole = above || marks.get(bit);
        marks.clear(bit);
        let mut b = bit + 1;
        for (_, child) in fields {
            mark_leaves(child, b, whole, marks);
            b += child.total_bits();
        }
    } else if above {
        marks.set(bit);
    }
}

fn scalar_code(st: ScalarType) -> &'static str {
    match st {
        ScalarType::Boolean => "?",
        ScalarType::Byte => "b",
        ScalarType::UByte => "B",
        ScalarType::Short => "h",
        ScalarType::UShort => "H",
        ScalarType::Int => "i",
        ScalarType::UInt => "I",
        ScalarType::Long => "l",
        ScalarType::ULong => "L",
        ScalarType::Float => "f",
        ScalarType::Double => "d",
        ScalarType::String => "s",
    }
}

fn scalar_from_code(c: char) -> Option<ScalarType> {
    Some(match c {
        '?' => ScalarType::Boolean,
        'b' => ScalarType::Byte,
        'B' => ScalarType::UByte,
        'h' => ScalarType::Short,
        'H' => ScalarType::UShort,
        'i' => ScalarType::Int,
        'I' => ScalarType::UInt,
        'l' => ScalarType::Long,
        'L' => ScalarType::ULong,
        'f' => ScalarType::Float,
        'd' => ScalarType::Double,
        's' => ScalarType::String,
        _ => return None,
    })
}

fn numpy_dtype(st: ScalarType) -> &'static str {
    match st {
        ScalarType::Boolean => "bool",
        ScalarType::Byte => "int8",
        ScalarType::UByte => "uint8",
        ScalarType::Short => "int16",
        ScalarType::UShort => "uint16",
        ScalarType::Int => "int32",
        ScalarType::UInt => "uint32",
        ScalarType::Long => "int64",
        ScalarType::ULong => "uint64",
        ScalarType::Float => "float32",
        ScalarType::Double => "float64",
        ScalarType::String => "str",
    }
}

/// The p4p type code for a descriptor: a string for scalars, arrays and
/// variants, a tuple `(code, id, members)` for structures and unions.
fn desc_to_py(py: Python<'_>, desc: &FieldDesc) -> PyResult<Py<PyAny>> {
    match desc {
        FieldDesc::Scalar(st) => scalar_code(*st).into_py_any(py),
        FieldDesc::ScalarArray(st) => format!("a{}", scalar_code(*st)).into_py_any(py),
        FieldDesc::Variant => "v".into_py_any(py),
        FieldDesc::VariantArray => "av".into_py_any(py),
        FieldDesc::Structure { struct_id, fields } => members_to_py(py, "S", struct_id, fields),
        FieldDesc::StructureArray { struct_id, fields } => {
            members_to_py(py, "aS", struct_id, fields)
        }
        FieldDesc::Union {
            struct_id,
            variants,
        } => members_to_py(py, "U", struct_id, variants),
        FieldDesc::UnionArray {
            struct_id,
            variants,
        } => members_to_py(py, "aU", struct_id, variants),
    }
}

fn members_to_py(
    py: Python<'_>,
    code: &str,
    id: &str,
    members: &[(String, FieldDesc)],
) -> PyResult<Py<PyAny>> {
    let items = members
        .iter()
        .map(|(n, d)| (n.clone(), desc_to_py(py, d)?).into_py_any(py))
        .collect::<PyResult<Vec<_>>>()?;
    let id: Py<PyAny> = if id.is_empty() {
        py.None()
    } else {
        id.into_py_any(py)?
    };
    (code, id, PyList::new(py, items)?).into_py_any(py)
}

/// Whether `spec` is a `(code, id, members)` compound spec rather than a
/// member list. Distinguished from a 3-member list by the leading string
/// type code (`"S"`, `"aS"`, `"U"`, `"aU"`); a member entry is a `(name,
/// spec)` pair, never a bare string in first position.
fn is_compound_spec(spec: &Bound<'_, PyAny>) -> bool {
    let Ok(t) = spec.cast::<PyTuple>() else {
        return false;
    };
    t.len() == 3
        && t.get_item(0)
            .is_ok_and(|item| item.cast::<PyString>().is_ok())
}

/// Parse one p4p type spec: a code string, a `(code, id, members)` tuple,
/// or a `Type`.
fn desc_from_py(spec: &Bound<'_, PyAny>) -> PyResult<FieldDesc> {
    if let Ok(t) = spec.cast::<Type>() {
        return Ok((*t.get().desc).clone());
    }
    if let Ok(s) = spec.cast::<PyString>() {
        let code = s.to_cow()?;
        let mut chars = code.chars();
        return match (chars.next(), chars.next(), chars.next()) {
            (Some('v'), None, _) => Ok(FieldDesc::Variant),
            (Some('a'), Some('v'), None) => Ok(FieldDesc::VariantArray),
            (Some(c), None, _) => scalar_from_code(c)
                .map(FieldDesc::Scalar)
                .ok_or_else(|| PyValueError::new_err(format!("unknown type code {code:?}"))),
            (Some('a'), Some(c), None) => scalar_from_code(c)
                .map(FieldDesc::ScalarArray)
                .ok_or_else(|| PyValueError::new_err(format!("unknown type code {code:?}"))),
            _ => Err(PyValueError::new_err(format!("unknown type code {code:?}"))),
        };
    }
    let tuple = spec.cast::<PyTuple>().map_err(|_| {
        PyTypeError::new_err(format!(
            "type spec must be a code string, a (code, id, members) tuple or a Type, not {}",
            spec.get_type()
                .name()
                .map(|n| n.to_string())
                .unwrap_or_default()
        ))
    })?;
    if tuple.len() != 3 {
        return Err(PyValueError::new_err(
            "compound type spec must be (code, id, members)",
        ));
    }
    let code: String = tuple.get_item(0)?.extract()?;
    let id_obj = tuple.get_item(1)?;
    let id: String = if id_obj.is_none() {
        String::new()
    } else {
        id_obj.extract()?
    };
    let members = members_from_py(&tuple.get_item(2)?)?;
    match code.as_str() {
        "S" => Ok(FieldDesc::Structure {
            struct_id: id,
            fields: members.into(),
        }),
        "aS" => Ok(FieldDesc::StructureArray {
            struct_id: id,
            fields: members.into(),
        }),
        "U" => Ok(FieldDesc::Union {
            struct_id: id,
            variants: members,
        }),
        "aU" => Ok(FieldDesc::UnionArray {
            struct_id: id,
            variants: members,
        }),
        other => Err(PyValueError::new_err(format!(
            "compound type code must be S, aS, U or aU, not {other:?}"
        ))),
    }
}

fn members_from_py(spec: &Bound<'_, PyAny>) -> PyResult<Vec<(String, FieldDesc)>> {
    if let Ok(t) = spec.cast::<Type>() {
        return match &*t.get().desc {
            FieldDesc::Structure { fields, .. } => Ok(fields.to_vec()),
            _ => Err(PyTypeError::new_err("member spec Type must be a structure")),
        };
    }
    let mut out = Vec::new();
    for item in spec.try_iter()? {
        let item = item?;
        let pair = item
            .cast::<PyTuple>()
            .map_err(|_| PyTypeError::new_err("each member must be a (name, spec) tuple"))?;
        if pair.len() != 2 {
            return Err(PyTypeError::new_err(
                "each member must be a (name, spec) tuple",
            ));
        }
        let name: String = pair.get_item(0)?.extract()?;
        out.push((name, desc_from_py(&pair.get_item(1)?)?));
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Type
// ---------------------------------------------------------------------------

/// A pvData type description (p4p `Type`).
#[pyclass(name = "Type", module = "repics._repics", frozen)]
pub struct Type {
    pub desc: Arc<FieldDesc>,
}

impl Type {
    pub fn from_desc(desc: Arc<FieldDesc>) -> Self {
        Type { desc }
    }

    fn fields(&self) -> PyResult<&[(String, FieldDesc)]> {
        match &*self.desc {
            FieldDesc::Structure { fields, .. } => Ok(fields),
            _ => Err(PyTypeError::new_err("not a structure type")),
        }
    }
}

#[pymethods]
impl Type {
    /// `Type(spec, id=None)`: `spec` is a list of `(name, code)` members,
    /// or a `(code, id, members)` tuple as returned by [`Type::aspy`] (so
    /// `Type(t.aspy())` round-trips), or another `Type`.
    #[new]
    #[pyo3(signature = (spec, id=None))]
    fn new(spec: &Bound<'_, PyAny>, id: Option<String>) -> PyResult<Self> {
        let desc = if spec.cast::<Type>().is_ok() || is_compound_spec(spec) {
            desc_from_py(spec)?
        } else {
            FieldDesc::Structure {
                struct_id: id.clone().unwrap_or_default(),
                fields: members_from_py(spec)?.into(),
            }
        };
        let desc = match (desc, id) {
            (FieldDesc::Structure { fields, .. }, Some(id)) => FieldDesc::Structure {
                struct_id: id,
                fields,
            },
            (d, _) => d,
        };
        Ok(Type {
            desc: Arc::new(desc),
        })
    }

    #[allow(non_snake_case)]
    fn getID(&self) -> String {
        match &*self.desc {
            FieldDesc::Structure { struct_id, .. }
            | FieldDesc::StructureArray { struct_id, .. }
            | FieldDesc::Union { struct_id, .. }
            | FieldDesc::UnionArray { struct_id, .. } => struct_id.clone(),
            _ => String::new(),
        }
    }

    fn keys(&self) -> PyResult<Vec<String>> {
        Ok(self.fields()?.iter().map(|(n, _)| n.clone()).collect())
    }

    fn items(&self, py: Python<'_>) -> PyResult<Vec<(String, Py<PyAny>)>> {
        self.fields()?
            .iter()
            .map(|(n, d)| Ok((n.clone(), member_type_to_py(py, d)?)))
            .collect()
    }

    fn has(&self, key: &str) -> bool {
        desc_at(&self.desc, key).is_some()
    }

    fn __contains__(&self, key: &str) -> bool {
        self.has(key)
    }

    fn __len__(&self) -> usize {
        self.desc.field_count()
    }

    fn __iter__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        PyList::new(py, self.keys()?)?
            .as_any()
            .try_iter()?
            .unbind()
            .into_py_any(py)
    }

    /// The member's `Type` for structures, its type code otherwise.
    fn __getitem__(&self, py: Python<'_>, key: &str) -> PyResult<Py<PyAny>> {
        match desc_at(&self.desc, key) {
            Some(d) => member_type_to_py(py, d),
            None => Err(PyKeyError::new_err(format!("no such member field {key:?}"))),
        }
    }

    /// The spec this type was (or could have been) built from.
    fn aspy(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        desc_to_py(py, &self.desc)
    }

    /// Build a `Value` of this type, optionally assigning `initial`.
    #[pyo3(signature = (initial=None))]
    fn __call__(&self, py: Python<'_>, initial: Option<&Bound<'_, PyAny>>) -> PyResult<Value> {
        Value::create(py, self.desc.clone(), initial)
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.cast::<Type>() {
            Ok(o) => o.get().desc == self.desc,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!("Type({})", self.desc)
    }
}

fn member_type_to_py(py: Python<'_>, d: &FieldDesc) -> PyResult<Py<PyAny>> {
    match d {
        FieldDesc::Structure { .. } => Type::from_desc(Arc::new(d.clone())).into_py_any(py),
        _ => desc_to_py(py, d),
    }
}

// ---------------------------------------------------------------------------
// Root and Value
// ---------------------------------------------------------------------------

pub struct Root {
    pub desc: Arc<FieldDesc>,
    /// Shared with the reads that convert it; a write meanwhile copies it.
    pub field: Arc<PvField>,
    pub marks: BitSet,
}

impl Root {
    /// Whether a structure that holds the field at `path` is marked.
    fn marked_above(&self, path: &str) -> bool {
        let above = path.match_indices('.').map(|(i, _)| &path[..i]);
        std::iter::once("")
            .chain(above)
            .any(|p| self.desc.bit_for_path(p).is_some_and(|b| self.marks.get(b)))
    }

    /// Each marked leaf (structure marks expanded) by the names that lead to
    /// it, never joined: a name may hold a dot.
    pub fn marked_leaves(&self) -> Vec<(Vec<&str>, &PvField)> {
        fn walk<'r>(
            (desc, field, bit): (&'r FieldDesc, &'r PvField, usize),
            (marks, above): (&BitSet, bool),
            names: &mut Vec<&'r str>,
            out: &mut Vec<(Vec<&'r str>, &'r PvField)>,
        ) {
            let marked = above || marks.get(bit);
            match (desc, field) {
                (FieldDesc::Structure { .. }, PvField::Structure(s)) => {
                    for (name, d, b) in children(desc, bit) {
                        if let Some(f) = s.get_field(name) {
                            names.push(name);
                            walk((d, f, b), (marks, marked), names, out);
                            names.pop();
                        }
                    }
                }
                _ if marked => out.push((names.clone(), field)),
                _ => {}
            }
        }
        let mut out = Vec::new();
        let root = (&*self.desc, &*self.field, 0);
        walk(root, (&self.marks, false), &mut Vec::new(), &mut out);
        out
    }

    fn mark_span(&mut self, path: &str, val: bool) -> bool {
        let Some(sub) = desc_at(&self.desc, path) else {
            return false;
        };
        let Some(start) = self.desc.bit_for_path(path) else {
            return false;
        };
        let end = start + sub.total_bits();
        if val {
            for b in start..end {
                self.marks.set(b);
            }
        } else {
            let mut cleared = BitSet::new();
            for b in self.marks.iter().filter(|b| *b < start || *b >= end) {
                cleared.set(b);
            }
            self.marks = cleared;
        }
        true
    }
}

/// A pvData structure value (p4p `Value`).
///
/// No Python runs while `root` is locked: it may read this Value again, or
/// hand the GIL to a thread that waits for the lock.
#[pyclass(name = "Value", module = "repics._repics", frozen)]
pub struct Value {
    root: Arc<Mutex<Root>>,
    prefix: String,
}

impl Value {
    /// What was read or received, `marks` as the wire has them.
    pub fn from_parts(desc: Arc<FieldDesc>, field: PvField, mut marks: BitSet) -> Self {
        mark_leaves(&desc, 0, false, &mut marks);
        Value {
            root: Arc::new(Mutex::new(Root {
                desc,
                field: Arc::new(field),
                marks,
            })),
            prefix: String::new(),
        }
    }

    pub fn create(
        py: Python<'_>,
        desc: Arc<FieldDesc>,
        initial: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let field = default_value_for(&desc);
        let v = Value::from_parts(desc, field, BitSet::new());
        if let Some(init) = initial {
            v.assign_at(py, "", init, || PyKeyError::new_err("view path vanished"))?;
        }
        Ok(v)
    }

    fn lock(&self) -> MutexGuard<'_, Root> {
        self.root.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// `(desc, field, marks)` of the whole root. Refuses a sub-structure
    /// view, since callers use this to put or post the root.
    pub fn snapshot(&self) -> PyResult<(Arc<FieldDesc>, PvField, BitSet)> {
        self.with_root(|g| (g.desc.clone(), (*g.field).clone(), g.marks.clone()))
    }

    /// Run `f` on the whole root under its lock, cloning nothing. Refuses a
    /// sub-structure view, as [`Self::snapshot`] does.
    pub fn with_root<R>(&self, f: impl FnOnce(&Root) -> R) -> PyResult<R> {
        if !self.prefix.is_empty() {
            return Err(PyTypeError::new_err(
                "a sub-structure view cannot be sent; pass the root Value",
            ));
        }
        Ok(f(&self.lock()))
    }

    /// The whole root with every member that is not marked at its default.
    pub fn marked_alone(&self) -> PyResult<(Arc<FieldDesc>, PvField, BitSet)> {
        self.with_root(|g| {
            let mut field = default_value_for(&g.desc);
            for (names, leaf) in g.marked_leaves() {
                if let Some(f) = member_mut(&mut field, names) {
                    *f = leaf.clone();
                }
            }
            (g.desc.clone(), field, g.marks.clone())
        })
    }

    /// Convert `obj` for the field at `path`, then store what it changes.
    fn assign_at(
        &self,
        py: Python<'_>,
        path: &str,
        obj: &Bound<'_, PyAny>,
        missing: impl Fn() -> PyErr,
    ) -> PyResult<()> {
        let desc = self.lock().desc.clone();
        let sub = desc_at(&desc, path).ok_or_else(&missing)?;
        let bit = desc.bit_for_path(path).unwrap_or(0);
        let mut changes = Vec::new();
        // Let go before the write, which would otherwise copy the root.
        let held = self.lock().field.clone();
        convert(py, sub, field_at(&held, path), &[], bit, obj, &mut changes)?;
        drop(held);
        let mut g = self.lock();
        let root = &mut *g;
        let target = field_at_mut(Arc::make_mut(&mut root.field), path).ok_or_else(&missing)?;
        for c in changes {
            *member_mut(target, c.names).ok_or_else(&missing)? = c.field;
            root.marks.set(c.bit);
        }
        Ok(())
    }

    /// The root's descriptor and value, to be converted once the lock is
    /// dropped.
    fn share(&self) -> (Arc<FieldDesc>, Arc<PvField>) {
        let g = self.lock();
        (g.desc.clone(), g.field.clone())
    }

    fn full(&self, key: &str) -> String {
        join(&self.prefix, key)
    }

    fn view(&self, path: String) -> Value {
        Value {
            root: self.root.clone(),
            prefix: path,
        }
    }

    fn item(&self, py: Python<'_>, key: &str) -> PyResult<Py<PyAny>> {
        let path = self.full(key);
        let missing = || PyKeyError::new_err(format!("no such member field {key:?}"));
        let (desc, root) = self.share();
        let sub = desc_at(&desc, &path).ok_or_else(missing)?;
        if matches!(sub, FieldDesc::Structure { .. }) {
            return self.view(path).into_py_any(py);
        }
        field_to_py(py, sub, field_at(&root, &path).ok_or_else(missing)?)
    }
}

fn located<'a>(
    desc: &'a FieldDesc,
    root: &'a PvField,
    path: &str,
) -> PyResult<(&'a FieldDesc, &'a PvField)> {
    desc_at(desc, path)
        .zip(field_at(root, path))
        .ok_or_else(|| PyKeyError::new_err(format!("no such member field {path:?}")))
}

/// Collect marked paths under `desc` (own bit `bit`, path `prefix`).
/// `inherited` means an ancestor is marked. With `expand`, marked
/// structures contribute their leaves instead of themselves.
fn collect_marked(
    desc: &FieldDesc,
    bit: usize,
    prefix: &str,
    marks: &BitSet,
    inherited: bool,
    expand: bool,
    out: &mut Vec<String>,
) {
    let marked = inherited || marks.get(bit);
    let is_struct = matches!(desc, FieldDesc::Structure { .. });
    if marked && !(expand && is_struct) {
        if !prefix.is_empty() {
            out.push(prefix.to_string());
        }
        if !expand {
            return;
        }
    }
    if is_struct {
        for (name, child, cbit) in children(desc, bit) {
            let path = join(prefix, name);
            collect_marked(child, cbit, &path, marks, marked && expand, expand, out);
        }
    }
}

#[pymethods]
impl Value {
    /// `Value(type, initial=None)`.
    #[new]
    #[pyo3(signature = (r#type, initial=None))]
    fn new(
        py: Python<'_>,
        r#type: &Bound<'_, PyAny>,
        initial: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let desc = match r#type.cast::<Type>() {
            Ok(t) => t.get().desc.clone(),
            Err(_) => Arc::new(desc_from_py(r#type)?),
        };
        Value::create(py, desc, initial)
    }

    fn __getitem__(&self, py: Python<'_>, key: &str) -> PyResult<Py<PyAny>> {
        self.item(py, key)
    }

    fn __setitem__(&self, py: Python<'_>, key: &str, val: &Bound<'_, PyAny>) -> PyResult<()> {
        self.assign_at(py, &self.full(key), val, || {
            PyKeyError::new_err(format!("no such member field {key:?}"))
        })
    }

    fn __getattr__(&self, py: Python<'_>, name: &str) -> PyResult<Py<PyAny>> {
        if name.starts_with('_') {
            return Err(PyAttributeError::new_err(name.to_string()));
        }
        self.item(py, name)
            .map_err(|_| PyAttributeError::new_err(format!("no such member field {name:?}")))
    }

    fn __setattr__(&self, py: Python<'_>, name: &str, val: &Bound<'_, PyAny>) -> PyResult<()> {
        if name.starts_with('_') {
            return Err(PyAttributeError::new_err(name.to_string()));
        }
        self.__setitem__(py, name, val)
    }

    #[pyo3(signature = (key, default=None))]
    fn get(&self, py: Python<'_>, key: &str, default: Option<Py<PyAny>>) -> PyResult<Py<PyAny>> {
        match self.item(py, key) {
            Ok(v) => Ok(v),
            Err(e) if e.is_instance_of::<PyKeyError>(py) => {
                Ok(default.unwrap_or_else(|| py.None()))
            }
            Err(e) => Err(e),
        }
    }

    fn has(&self, key: &str) -> bool {
        desc_at(&self.lock().desc, &self.full(key)).is_some()
    }

    fn __contains__(&self, key: &str) -> bool {
        self.has(key)
    }

    fn keys(&self) -> PyResult<Vec<String>> {
        let g = self.lock();
        match desc_at(&g.desc, &self.prefix) {
            Some(FieldDesc::Structure { fields, .. }) => {
                Ok(fields.iter().map(|(n, _)| n.clone()).collect())
            }
            Some(_) => Err(PyTypeError::new_err("not a structure")),
            None => Err(PyKeyError::new_err(format!(
                "no such member field {:?}",
                self.prefix
            ))),
        }
    }

    /// The members of this structure, or of member `key`.
    #[pyo3(signature = (key=None))]
    fn items(&self, py: Python<'_>, key: Option<&str>) -> PyResult<Vec<(String, Py<PyAny>)>> {
        let of = self.view(self.full(key.unwrap_or("")));
        of.keys()?
            .into_iter()
            .map(|k| Ok((k.clone(), of.item(py, &k)?)))
            .collect()
    }

    fn __iter__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        PyList::new(py, self.keys()?)?
            .as_any()
            .try_iter()?
            .unbind()
            .into_py_any(py)
    }

    fn __len__(&self) -> usize {
        desc_at(&self.lock().desc, &self.prefix).map_or(0, |d| d.field_count())
    }

    #[allow(non_snake_case)]
    fn getID(&self) -> PyResult<String> {
        let g = self.lock();
        match desc_at(&g.desc, &self.prefix) {
            Some(FieldDesc::Structure { struct_id, .. }) => Ok(struct_id.clone()),
            _ => Err(PyTypeError::new_err("not a structure")),
        }
    }

    /// The `Type` of this structure, or of member `field`.
    #[pyo3(signature = (field=None))]
    fn r#type(&self, py: Python<'_>, field: Option<&str>) -> PyResult<Py<PyAny>> {
        let path = self.full(field.unwrap_or(""));
        let desc = self.lock().desc.clone();
        match desc_at(&desc, &path) {
            Some(d) => member_type_to_py(py, d),
            None => Err(PyKeyError::new_err(format!(
                "no such member field {:?}",
                field.unwrap_or("")
            ))),
        }
    }

    /// True if any of `fields` (or, with none given, anything) is marked
    /// changed. A field counts as changed when it, an ancestor, or a
    /// descendant is marked.
    #[pyo3(signature = (*fields))]
    fn changed(&self, fields: &Bound<'_, PyTuple>) -> PyResult<bool> {
        let names: Vec<String> = if fields.is_empty() {
            vec![String::new()]
        } else {
            fields.extract()?
        };
        let g = self.lock();
        for name in names {
            let path = self.full(&name);
            let Some(sub) = desc_at(&g.desc, &path) else {
                return Err(PyKeyError::new_err(format!(
                    "no such member field {name:?}"
                )));
            };
            let start = g.desc.bit_for_path(&path).unwrap_or(0);
            let end = start + sub.total_bits();
            if g.marks.any_in(start..end) || g.marked_above(&path) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// `changedSet`, by the other name p4p has for it.
    #[allow(non_snake_case)]
    #[pyo3(signature = (expand=false, parents=false))]
    fn asSet(&self, py: Python<'_>, expand: bool, parents: bool) -> PyResult<Py<PySet>> {
        self.changedSet(py, expand, parents)
    }

    /// The set of marked field paths, relative to this view.
    #[allow(non_snake_case)]
    #[pyo3(signature = (expand=false, parents=false))]
    fn changedSet(&self, py: Python<'_>, expand: bool, parents: bool) -> PyResult<Py<PySet>> {
        let g = self.lock();
        let Some(sub) = desc_at(&g.desc, &self.prefix) else {
            return Err(PyKeyError::new_err("view path vanished"));
        };
        let bit = g.desc.bit_for_path(&self.prefix).unwrap_or(0);
        let above = g.marked_above(&self.prefix);
        let mut paths = Vec::new();
        collect_marked(sub, bit, "", &g.marks, above, expand, &mut paths);
        drop(g);
        let mut out: BTreeSet<String> = paths.into_iter().collect();
        if parents {
            for path in out.clone() {
                let mut p = path.as_str();
                while let Some(i) = p.rfind('.') {
                    p = &p[..i];
                    out.insert(p.to_string());
                }
            }
        }
        let set = PySet::empty(py)?;
        for p in out {
            set.add(p)?;
        }
        Ok(set.unbind())
    }

    /// Mark `field` (or, with none, every field of this view) as changed.
    #[pyo3(signature = (field=None, val=true))]
    fn mark(&self, field: Option<&str>, val: bool) -> PyResult<()> {
        let path = self.full(field.unwrap_or(""));
        let mut g = self.lock();
        if field.is_some() {
            let Some(bit) = g.desc.bit_for_path(&path) else {
                return Err(PyKeyError::new_err(format!(
                    "no such member field {:?}",
                    field.unwrap_or("")
                )));
            };
            if val {
                g.marks.set(bit);
            } else {
                g.mark_span(&path, false);
            }
            return Ok(());
        }
        if !g.mark_span(&path, val) {
            return Err(PyKeyError::new_err("view path vanished"));
        }
        Ok(())
    }

    #[pyo3(signature = (field=None))]
    fn unmark(&self, field: Option<&str>) -> PyResult<()> {
        self.mark(field, false)
    }

    /// Select union member `selector` (a name, or `None` to unselect) of
    /// union field `field`.
    #[pyo3(signature = (field, selector=None))]
    fn select(&self, field: &str, selector: Option<&str>) -> PyResult<()> {
        let path = self.full(field);
        let mut g = self.lock();
        let root = &mut *g;
        let desc = root.desc.clone();
        let Some(FieldDesc::Union { variants, .. }) = desc_at(&desc, &path) else {
            return Err(PyKeyError::new_err(format!(
                "no such union field {field:?}"
            )));
        };
        let target = field_at_mut(Arc::make_mut(&mut root.field), &path)
            .ok_or_else(|| PyKeyError::new_err(format!("no such union field {field:?}")))?;
        *target = match selector {
            None => PvField::Union {
                selector: -1,
                variant_name: String::new(),
                value: Box::new(PvField::Null),
            },
            Some(name) => {
                let (idx, (vname, vdesc)) = variants
                    .iter()
                    .enumerate()
                    .find(|(_, (n, _))| n == name)
                    .ok_or_else(|| PyKeyError::new_err(format!("union has no member {name:?}")))?;
                PvField::Union {
                    selector: idx as i32,
                    variant_name: vname.clone(),
                    value: Box::new(default_value_for(vdesc)),
                }
            }
        };
        if let Some(bit) = desc.bit_for_path(&path) {
            root.marks.set(bit);
        }
        Ok(())
    }

    /// A dict of this structure, or of member `name`; nested structures
    /// become dicts, or what `wrapper` makes of a list of pairs. A list in
    /// place of `name` is `fields`, the members to take.
    #[pyo3(signature = (name=None, wrapper=None, fields=None))]
    fn todict(
        &self,
        py: Python<'_>,
        name: Option<Names>,
        wrapper: Option<&Bound<'_, PyAny>>,
        fields: Option<Vec<String>>,
    ) -> PyResult<Py<PyAny>> {
        let (name, fields) = match name {
            Some(Names::One(name)) => (name, fields),
            Some(Names::Many(fields)) => (String::new(), Some(fields)),
            None => (String::new(), fields),
        };
        let plain = wrapper.map_or(Plain::Dict, Plain::Wrapped);
        let (desc, root) = self.share();
        match (located(&desc, &root, &self.full(&name))?, fields) {
            ((desc, field), None) => to_py(py, desc, field, Some(plain)),
            (
                (
                    FieldDesc::Structure {
                        fields: members, ..
                    },
                    PvField::Structure(s),
                ),
                Some(only),
            ) => members_to_plain(py, members, s, Some(&only), plain),
            _ => Err(PyTypeError::new_err("not a structure")),
        }
    }

    /// A list of `(name, value)` pairs of this structure, or of member
    /// `name`; nested structures become lists.
    #[pyo3(signature = (name=None))]
    fn tolist(&self, py: Python<'_>, name: Option<&str>) -> PyResult<Py<PyAny>> {
        let (desc, root) = self.share();
        let (desc, field) = located(&desc, &root, &self.full(name.unwrap_or("")))?;
        to_py(py, desc, field, Some(Plain::List))
    }

    fn tostr(&self) -> PyResult<String> {
        let g = self.lock();
        let field = field_at(&g.field, &self.prefix)
            .ok_or_else(|| PyKeyError::new_err("view path vanished"))?;
        Ok(render_value(field))
    }

    fn __repr__(&self) -> PyResult<String> {
        let g = self.lock();
        let desc = desc_at(&g.desc, &self.prefix)
            .ok_or_else(|| PyKeyError::new_err("view path vanished"))?;
        let id = match desc {
            FieldDesc::Structure { struct_id, .. } => struct_id.as_str(),
            _ => "",
        };
        let field = field_at(&g.field, &self.prefix)
            .ok_or_else(|| PyKeyError::new_err("view path vanished"))?;
        Ok(format!("Value({id:?}, {})", render_value(field).trim_end()))
    }

    fn __str__(&self) -> PyResult<String> {
        self.tostr()
    }
}

// ---------------------------------------------------------------------------
// PvField -> Python
// ---------------------------------------------------------------------------

pub fn scalar_to_py(py: Python<'_>, v: &ScalarValue) -> PyResult<Py<PyAny>> {
    match v {
        ScalarValue::Boolean(b) => b.into_py_any(py),
        ScalarValue::Byte(x) => x.into_py_any(py),
        ScalarValue::UByte(x) => x.into_py_any(py),
        ScalarValue::Short(x) => x.into_py_any(py),
        ScalarValue::UShort(x) => x.into_py_any(py),
        ScalarValue::Int(x) => x.into_py_any(py),
        ScalarValue::UInt(x) => x.into_py_any(py),
        ScalarValue::Long(x) => x.into_py_any(py),
        ScalarValue::ULong(x) => x.into_py_any(py),
        ScalarValue::Float(x) => x.into_py_any(py),
        ScalarValue::Double(x) => x.into_py_any(py),
        ScalarValue::String(s) => s.as_str_lossy().into_py_any(py),
    }
}

/// A read-only numpy array over `data`, no element copied.
fn arc_to_numpy<T: Element + Copy + Send + Sync + 'static>(
    py: Python<'_>,
    data: &PvArray<T>,
) -> PyResult<Py<PyAny>> {
    crate::value::shared_to_numpy(py, data)
}

pub fn typed_array_to_py(py: Python<'_>, arr: &TypedScalarArray) -> PyResult<Py<PyAny>> {
    match arr {
        TypedScalarArray::Boolean(a) => arc_to_numpy(py, a),
        TypedScalarArray::Byte(a) => arc_to_numpy(py, a),
        TypedScalarArray::UByte(a) => arc_to_numpy(py, a),
        TypedScalarArray::Short(a) => arc_to_numpy(py, a),
        TypedScalarArray::UShort(a) => arc_to_numpy(py, a),
        TypedScalarArray::Int(a) => arc_to_numpy(py, a),
        TypedScalarArray::UInt(a) => arc_to_numpy(py, a),
        TypedScalarArray::Long(a) => arc_to_numpy(py, a),
        TypedScalarArray::ULong(a) => arc_to_numpy(py, a),
        TypedScalarArray::Float(a) => arc_to_numpy(py, a),
        TypedScalarArray::Double(a) => arc_to_numpy(py, a),
        TypedScalarArray::String(a) => {
            let items = a
                .iter()
                .map(|s| s.as_str_lossy().into_py_any(py))
                .collect::<PyResult<Vec<_>>>()?;
            Ok(PyList::new(py, items)?.into_any().unbind())
        }
    }
}

fn untyped_array_to_py(py: Python<'_>, st: ScalarType, v: &[ScalarValue]) -> PyResult<Py<PyAny>> {
    match TypedScalarArray::from_scalar_values(v, st) {
        Some(t) => typed_array_to_py(py, &t),
        None => {
            let items = v
                .iter()
                .map(|s| scalar_to_py(py, s))
                .collect::<PyResult<Vec<_>>>()?;
            Ok(PyList::new(py, items)?.into_any().unbind())
        }
    }
}

/// A structure of an array, a union or a variant. These are stored and sent
/// whole and carry no marks, so all of it counts as set.
fn detached(desc: &FieldDesc, field: &PvField) -> Value {
    let marks = BitSet::all_set(desc.total_bits());
    Value::from_parts(Arc::new(desc.clone()), field.clone(), marks)
}

/// The first argument of `Value.todict`.
#[derive(FromPyObject)]
enum Names {
    One(String),
    Many(Vec<String>),
}

/// What a structure becomes in place of a `Value`, at every depth.
#[derive(Clone, Copy)]
enum Plain<'a> {
    Dict,
    /// A list of `(name, value)` pairs.
    List,
    /// What this callable returns for that list.
    Wrapped(&'a Bound<'a, PyAny>),
}

/// The members of `s`, or those that `only` names.
fn members_to_plain(
    py: Python<'_>,
    members: &[(String, FieldDesc)],
    s: &PvStructure,
    only: Option<&[String]>,
    plain: Plain<'_>,
) -> PyResult<Py<PyAny>> {
    let pairs = members
        .iter()
        .filter(|(name, _)| only.is_none_or(|o| o.contains(name)))
        .filter_map(|(name, d)| Some((name, d, s.get_field(name)?)))
        .map(|(name, d, v)| Ok((name, to_py(py, d, v, Some(plain))?)));
    match plain {
        Plain::Dict => {
            let out = PyDict::new(py);
            for pair in pairs {
                let (name, v) = pair?;
                out.set_item(name, v)?;
            }
            out.into_py_any(py)
        }
        Plain::List => pairs.collect::<PyResult<Vec<_>>>()?.into_py_any(py),
        Plain::Wrapped(f) => Ok(f.call1((pairs.collect::<PyResult<Vec<_>>>()?,))?.unbind()),
    }
}

/// Structures become detached `Value`s.
pub fn field_to_py(py: Python<'_>, desc: &FieldDesc, field: &PvField) -> PyResult<Py<PyAny>> {
    to_py(py, desc, field, None)
}

fn to_py(
    py: Python<'_>,
    desc: &FieldDesc,
    field: &PvField,
    plain: Option<Plain<'_>>,
) -> PyResult<Py<PyAny>> {
    match (desc, field) {
        (_, PvField::Scalar(v)) => scalar_to_py(py, v),
        (_, PvField::ScalarArrayTyped(a)) => typed_array_to_py(py, a),
        (FieldDesc::ScalarArray(st), PvField::ScalarArray(v)) => untyped_array_to_py(py, *st, v),
        (_, PvField::ScalarArray(v)) => {
            let st = v.first().map_or(ScalarType::Double, |s| s.scalar_type());
            untyped_array_to_py(py, st, v)
        }
        (
            FieldDesc::Structure {
                fields: members, ..
            },
            PvField::Structure(s),
        ) => match plain {
            Some(plain) => members_to_plain(py, members, s, None, plain),
            None => detached(desc, field).into_py_any(py),
        },
        (FieldDesc::StructureArray { struct_id, fields }, PvField::StructureArray(items)) => {
            let elem = FieldDesc::Structure {
                struct_id: struct_id.clone(),
                fields: fields.clone(),
            };
            let out = items
                .iter()
                .map(|it| match it {
                    Some(s) => to_py(py, &elem, &PvField::Structure(s.clone()), plain),
                    None => Ok(py.None()),
                })
                .collect::<PyResult<Vec<_>>>()?;
            Ok(PyList::new(py, out)?.into_any().unbind())
        }
        (
            FieldDesc::Union { variants, .. },
            PvField::Union {
                selector, value, ..
            },
        ) => match variants.get(usize::try_from(*selector).unwrap_or(usize::MAX)) {
            Some((_, vdesc)) => to_py(py, vdesc, value, plain),
            None => Ok(py.None()),
        },
        (FieldDesc::UnionArray { variants, .. }, PvField::UnionArray(items)) => {
            let out = items
                .iter()
                .map(|it| match it {
                    Some(UnionItem {
                        selector, value, ..
                    }) => match variants.get(usize::try_from(*selector).unwrap_or(usize::MAX)) {
                        Some((_, vdesc)) => to_py(py, vdesc, value, plain),
                        None => Ok(py.None()),
                    },
                    None => Ok(py.None()),
                })
                .collect::<PyResult<Vec<_>>>()?;
            Ok(PyList::new(py, out)?.into_any().unbind())
        }
        (_, PvField::Variant(v)) => variant_to_py(py, v, plain),
        (_, PvField::VariantArray(items)) => {
            let out = items
                .iter()
                .map(|it| match it {
                    Some(v) => variant_to_py(py, v, plain),
                    None => Ok(py.None()),
                })
                .collect::<PyResult<Vec<_>>>()?;
            Ok(PyList::new(py, out)?.into_any().unbind())
        }
        (_, PvField::Null) => Ok(py.None()),
        (d, f) => Err(PyTypeError::new_err(format!(
            "value {f} does not fit descriptor {d}"
        ))),
    }
}

fn variant_to_py(
    py: Python<'_>,
    v: &VariantValue,
    plain: Option<Plain<'_>>,
) -> PyResult<Py<PyAny>> {
    match (&v.desc, &v.value) {
        (_, PvField::Null) => Ok(py.None()),
        (Some(d), f) => to_py(py, d, f, plain),
        (None, f) => to_py(py, &f.descriptor(), f, plain),
    }
}

// ---------------------------------------------------------------------------
// Python -> PvField
// ---------------------------------------------------------------------------

fn type_name(obj: &Bound<'_, PyAny>) -> String {
    obj.get_type()
        .name()
        .map(|n| n.to_string())
        .unwrap_or_default()
}

fn is_text(obj: &Bound<'_, PyAny>) -> bool {
    obj.is_instance_of::<PyString>() || obj.is_instance_of::<PyBytes>()
}

/// A `str`, or the UTF-8 that `bytes` hold; `None` for any other object.
fn text<'a>(obj: &'a Bound<'_, PyAny>) -> PyResult<Option<Cow<'a, str>>> {
    if let Ok(b) = obj.cast::<PyBytes>() {
        let s: String = b.call_method0("decode")?.extract()?;
        return Ok(Some(s.into()));
    }
    obj.cast::<PyString>().ok().map(|s| s.to_cow()).transpose()
}

pub fn py_to_scalar(obj: &Bound<'_, PyAny>, st: ScalarType) -> PyResult<ScalarValue> {
    if let Some(s) = text(obj)? {
        return ScalarValue::parse(st, &s).map_err(PyValueError::new_err);
    }
    if let Ok(b) = obj.cast::<PyBool>() {
        let b = b.is_true();
        return Ok(match st {
            ScalarType::Boolean => ScalarValue::Boolean(b),
            ScalarType::String => ScalarValue::String(if b { "true" } else { "false" }.into()),
            _ => int_to_scalar(b as i128, st),
        });
    }
    if st == ScalarType::String {
        return Ok(ScalarValue::String(obj.str()?.to_cow()?.as_ref().into()));
    }
    if obj.cast::<PyInt>().is_ok() {
        let i: i128 = obj.extract()?;
        return Ok(match st {
            ScalarType::Boolean => ScalarValue::Boolean(i != 0),
            ScalarType::Float => ScalarValue::Float(i as f32),
            ScalarType::Double => ScalarValue::Double(i as f64),
            _ => int_to_scalar(i, st),
        });
    }
    if obj.cast::<PyFloat>().is_ok() {
        let f: f64 = obj.extract()?;
        return Ok(float_to_scalar(f, st));
    }
    // numpy scalars and anything else with __index__ / __float__.
    if let Ok(i) = obj.extract::<i128>() {
        return Ok(match st {
            ScalarType::Boolean => ScalarValue::Boolean(i != 0),
            ScalarType::Float => ScalarValue::Float(i as f32),
            ScalarType::Double => ScalarValue::Double(i as f64),
            _ => int_to_scalar(i, st),
        });
    }
    if let Ok(f) = obj.extract::<f64>() {
        return Ok(float_to_scalar(f, st));
    }
    Err(PyTypeError::new_err(format!(
        "cannot assign {} to a {st:?} field",
        type_name(obj)
    )))
}

fn int_to_scalar(i: i128, st: ScalarType) -> ScalarValue {
    match st {
        ScalarType::Boolean => ScalarValue::Boolean(i != 0),
        ScalarType::Byte => ScalarValue::Byte(i as i8),
        ScalarType::UByte => ScalarValue::UByte(i as u8),
        ScalarType::Short => ScalarValue::Short(i as i16),
        ScalarType::UShort => ScalarValue::UShort(i as u16),
        ScalarType::Int => ScalarValue::Int(i as i32),
        ScalarType::UInt => ScalarValue::UInt(i as u32),
        ScalarType::Long => ScalarValue::Long(i as i64),
        ScalarType::ULong => ScalarValue::ULong(i as u64),
        ScalarType::Float => ScalarValue::Float(i as f32),
        ScalarType::Double => ScalarValue::Double(i as f64),
        ScalarType::String => ScalarValue::String(i.to_string().into()),
    }
}

fn float_to_scalar(f: f64, st: ScalarType) -> ScalarValue {
    match st {
        ScalarType::Float => ScalarValue::Float(f as f32),
        ScalarType::Double => ScalarValue::Double(f),
        ScalarType::String => ScalarValue::String(f.to_string().into()),
        _ => int_to_scalar(f as i128, st),
    }
}

fn numpy_1d<'py, T: Element>(
    py: Python<'py>,
    obj: &Bound<'py, PyAny>,
    dtype: &str,
) -> PyResult<PyReadonlyArray1<'py, T>> {
    let np = py.import("numpy")?;
    let kwargs = PyDict::new(py);
    kwargs.set_item("dtype", dtype)?;
    let arr = np.getattr("asarray")?.call((obj,), Some(&kwargs))?;
    let arr = if arr.getattr("ndim")?.extract::<usize>()? != 1 {
        arr.call_method0("ravel")?
    } else {
        arr
    };
    Ok(arr.extract::<PyReadonlyArray1<T>>()?)
}

fn to_arc<T: Element + Copy + Send + Sync>(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
    dtype: &str,
) -> PyResult<PvArray<T>> {
    let a = numpy_1d::<T>(py, obj, dtype)?;
    Ok(crate::value::numpy_items(&a)?.into())
}

pub fn py_to_array(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
    st: ScalarType,
) -> PyResult<TypedScalarArray> {
    let d = numpy_dtype(st);
    Ok(match st {
        ScalarType::Boolean => TypedScalarArray::Boolean(to_arc(py, obj, d)?),
        ScalarType::Byte => TypedScalarArray::Byte(to_arc(py, obj, d)?),
        ScalarType::UByte => TypedScalarArray::UByte(to_arc(py, obj, d)?),
        ScalarType::Short => TypedScalarArray::Short(to_arc(py, obj, d)?),
        ScalarType::UShort => TypedScalarArray::UShort(to_arc(py, obj, d)?),
        ScalarType::Int => TypedScalarArray::Int(to_arc(py, obj, d)?),
        ScalarType::UInt => TypedScalarArray::UInt(to_arc(py, obj, d)?),
        ScalarType::Long => TypedScalarArray::Long(to_arc(py, obj, d)?),
        ScalarType::ULong => TypedScalarArray::ULong(to_arc(py, obj, d)?),
        ScalarType::Float => TypedScalarArray::Float(to_arc(py, obj, d)?),
        ScalarType::Double => TypedScalarArray::Double(to_arc(py, obj, d)?),
        ScalarType::String => {
            let empty = |b: &Bound<'_, PyBytes>| b.as_bytes().is_empty();
            let items = if obj.cast::<PyBytes>().is_ok_and(empty) {
                vec![]
            } else if let Some(s) = text(obj)? {
                vec![s.as_ref().into()]
            } else {
                obj.try_iter()?
                    .map(|it| {
                        let it = it?;
                        Ok(match text(&it)? {
                            Some(s) => s.as_ref().into(),
                            None => it.str()?.to_cow()?.as_ref().into(),
                        })
                    })
                    .collect::<PyResult<Vec<_>>>()?
            };
            TypedScalarArray::String(items.into())
        }
    })
}

/// The descriptor a Python object implies when assigned to a variant.
fn infer_desc(obj: &Bound<'_, PyAny>) -> PyResult<Option<FieldDesc>> {
    if obj.is_none() {
        return Ok(None);
    }
    if let Ok(v) = obj.cast::<Value>() {
        let v = v.get();
        let g = v.lock();
        return Ok(desc_at(&g.desc, &v.prefix).cloned());
    }
    if obj.cast::<PyBool>().is_ok() {
        return Ok(Some(FieldDesc::Scalar(ScalarType::Boolean)));
    }
    if obj.cast::<PyInt>().is_ok() {
        return Ok(Some(FieldDesc::Scalar(ScalarType::Long)));
    }
    if obj.cast::<PyFloat>().is_ok() {
        return Ok(Some(FieldDesc::Scalar(ScalarType::Double)));
    }
    if is_text(obj) {
        return Ok(Some(FieldDesc::Scalar(ScalarType::String)));
    }
    if obj.hasattr("dtype")? && obj.hasattr("shape")? {
        let kind: String = obj.getattr("dtype")?.getattr("kind")?.extract()?;
        let size: usize = obj.getattr("dtype")?.getattr("itemsize")?.extract()?;
        let st = match (kind.as_str(), size) {
            ("b", _) => ScalarType::Boolean,
            ("i", 1) => ScalarType::Byte,
            ("i", 2) => ScalarType::Short,
            ("i", 4) => ScalarType::Int,
            ("i", _) => ScalarType::Long,
            ("u", 1) => ScalarType::UByte,
            ("u", 2) => ScalarType::UShort,
            ("u", 4) => ScalarType::UInt,
            ("u", _) => ScalarType::ULong,
            ("f", 4) => ScalarType::Float,
            ("f", _) => ScalarType::Double,
            _ => ScalarType::String,
        };
        let ndim: usize = obj.getattr("ndim")?.extract()?;
        return Ok(Some(if ndim == 0 {
            FieldDesc::Scalar(st)
        } else {
            FieldDesc::ScalarArray(st)
        }));
    }
    if let Ok(list) = obj.cast::<PyList>() {
        let all_str = list.len() > 0 && list.iter().all(|e| is_text(&e));
        return Ok(Some(FieldDesc::ScalarArray(if all_str {
            ScalarType::String
        } else {
            ScalarType::Double
        })));
    }
    if let Ok(i) = obj.extract::<i128>() {
        let _ = i;
        return Ok(Some(FieldDesc::Scalar(ScalarType::Long)));
    }
    if obj.extract::<f64>().is_ok() {
        return Ok(Some(FieldDesc::Scalar(ScalarType::Double)));
    }
    Err(PyTypeError::new_err(format!(
        "cannot infer a pvData type for {}",
        type_name(obj)
    )))
}

/// Build a fresh field of `desc` from `obj`.
fn build(py: Python<'_>, desc: &FieldDesc, obj: &Bound<'_, PyAny>) -> PyResult<PvField> {
    Ok(build_onto(py, desc, None, obj)?.unwrap_or_else(|| default_value_for(desc)))
}

/// `held` with what `obj` assigns in it, `None` when that is nothing.
fn build_onto(
    py: Python<'_>,
    desc: &FieldDesc,
    held: Option<&PvField>,
    obj: &Bound<'_, PyAny>,
) -> PyResult<Option<PvField>> {
    let mut changes = Vec::new();
    convert(py, desc, held, &[], 0, obj, &mut changes)?;
    match changes.as_slice() {
        [] => return Ok(None),
        [whole] if whole.names.is_empty() => return Ok(changes.pop().map(|c| c.field)),
        _ => {}
    }
    let mut f = held.cloned().unwrap_or_else(|| default_value_for(desc));
    for c in changes {
        *member_mut(&mut f, c.names.iter().copied())
            .ok_or_else(|| PyKeyError::new_err(c.names.join(".")))? = c.field;
    }
    Ok(Some(f))
}

fn pick_union_variant(variants: &[(String, FieldDesc)], obj: &Bound<'_, PyAny>) -> PyResult<usize> {
    // A dict has no type to infer; it can only be a structure.
    let is_dict = obj.is_instance_of::<PyDict>();
    let wanted = if is_dict { None } else { infer_desc(obj)? };
    if let Some(w @ FieldDesc::Structure { .. }) = &wanted {
        return member_for(variants, None, w);
    }
    let pred = |d: &FieldDesc| -> bool {
        match (&wanted, d) {
            (None, FieldDesc::Structure { .. }) => is_dict,
            (
                Some(FieldDesc::Scalar(ScalarType::String)),
                FieldDesc::Scalar(ScalarType::String),
            ) => true,
            (
                Some(FieldDesc::Scalar(ScalarType::Boolean)),
                FieldDesc::Scalar(ScalarType::Boolean),
            ) => true,
            (Some(FieldDesc::Scalar(ScalarType::Long)), FieldDesc::Scalar(st)) => {
                !matches!(st, ScalarType::String | ScalarType::Boolean)
            }
            (Some(FieldDesc::Scalar(ScalarType::Double)), FieldDesc::Scalar(st)) => {
                matches!(st, ScalarType::Double | ScalarType::Float)
            }
            (Some(FieldDesc::ScalarArray(w)), FieldDesc::ScalarArray(st)) => w == st,
            _ => false,
        }
    };
    if let Some(i) = variants.iter().position(|(_, d)| pred(d)) {
        return Ok(i);
    }
    // Second pass: any array member for an array, any numeric for a number.
    let loose = |d: &FieldDesc| -> bool {
        match (&wanted, d) {
            (Some(FieldDesc::ScalarArray(_)), FieldDesc::ScalarArray(_)) => true,
            (Some(FieldDesc::Scalar(ScalarType::Double)), FieldDesc::Scalar(st)) => {
                !matches!(st, ScalarType::String | ScalarType::Boolean)
            }
            _ => false,
        }
    };
    if let Some(i) = variants.iter().position(|(_, d)| loose(d)) {
        return Ok(i);
    }
    Err(PyValueError::new_err(format!(
        "no union member accepts a {}; select one with (name, value)",
        type_name(obj)
    )))
}

/// The union that `obj` makes of `held`, `None` when it assigns nothing. What
/// goes into the member selected there leaves that member's other fields
/// alone; a bare Value is a member of its own.
fn build_union(
    py: Python<'_>,
    variants: &[(String, FieldDesc)],
    held: Option<&PvField>,
    obj: &Bound<'_, PyAny>,
) -> PyResult<Option<PvField>> {
    if obj.is_none() {
        return Ok(Some(PvField::Union {
            selector: -1,
            variant_name: String::new(),
            value: Box::new(PvField::Null),
        }));
    }
    let selected = match held {
        Some(PvField::Union {
            selector, value, ..
        }) => usize::try_from(*selector).ok().zip(Some(&**value)),
        _ => None,
    };
    let (idx, payload) = if let Ok(t) = obj.cast::<PyTuple>() {
        if t.len() != 2 {
            return Err(PyValueError::new_err(
                "union assignment tuple must be (member, value)",
            ));
        }
        let name: String = t.get_item(0)?.extract()?;
        let idx = variants
            .iter()
            .position(|(n, _)| *n == name)
            .ok_or_else(|| PyKeyError::new_err(format!("union has no member {name:?}")))?;
        (idx, t.get_item(1)?)
    } else {
        let structure = |i: &usize| matches!(variants[*i].1, FieldDesc::Structure { .. });
        let idx = match selected.map(|(i, _)| i).filter(structure) {
            Some(i) if obj.is_instance_of::<PyDict>() => i,
            _ => pick_union_variant(variants, obj)?,
        };
        (idx, obj.clone())
    };
    let (name, desc) = &variants[idx];
    let onto = selected
        .filter(|(i, _)| *i == idx && !obj.is_instance_of::<Value>())
        .map(|(_, value)| value);
    let value = match build_onto(py, desc, onto, &payload)? {
        Some(value) => value,
        None if onto.is_some() => return Ok(None),
        None => default_value_for(desc),
    };
    Ok(Some(PvField::Union {
        selector: idx as i32,
        variant_name: name.clone(),
        value: Box::new(value),
    }))
}

/// A variant takes a Value as it is, with the members that are not marked.
fn build_variant(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<VariantValue> {
    if let Ok(v) = obj.cast::<Value>() {
        let v = v.get();
        let (desc, root) = v.share();
        let (desc, value) = located(&desc, &root, &v.prefix)?;
        return Ok(VariantValue {
            desc: Some(desc.clone()),
            value: value.clone(),
        });
    }
    match infer_desc(obj)? {
        None => Ok(VariantValue {
            desc: None,
            value: PvField::Null,
        }),
        Some(desc) => {
            let value = build(py, &desc, obj)?;
            Ok(VariantValue {
                desc: Some(desc),
                value,
            })
        }
    }
}

/// A converted member: the field to store, the names that lead to it from the
/// target (never joined: a name may hold a dot), and its bit.
struct Change<'a> {
    names: Vec<&'a str>,
    bit: usize,
    field: PvField,
}

fn child<'a>(
    members: &[(&'a str, &'a FieldDesc, usize)],
    key: &str,
) -> PyResult<(&'a str, &'a FieldDesc, usize)> {
    members
        .iter()
        .find(|(n, _, _)| *n == key)
        .copied()
        .ok_or_else(|| PyKeyError::new_err(format!("no such member field {key:?}")))
}

/// `field` as the object that assigns it to a field of type `to`. A bare
/// value has lost its type, so what goes into a union names its member.
fn member_to_py(
    py: Python<'_>,
    to: &FieldDesc,
    from: &FieldDesc,
    field: &PvField,
) -> PyResult<Py<PyAny>> {
    match (to, from, field) {
        (
            FieldDesc::Union { variants: to, .. },
            FieldDesc::Union { variants, .. },
            PvField::Union {
                selector, value, ..
            },
        ) => selected_to_py(py, to, variants, *selector, value),
        (FieldDesc::Union { variants: to, .. }, _, PvField::Variant(v)) => {
            into_union(py, to, None, v.desc.as_ref(), &v.value)
        }
        (
            FieldDesc::UnionArray { variants: to, .. },
            FieldDesc::UnionArray { variants, .. },
            PvField::UnionArray(items),
        ) => items
            .iter()
            .map(|it| match it {
                Some(it) => selected_to_py(py, to, variants, it.selector, &it.value),
                None => Ok(py.None()),
            })
            .collect::<PyResult<Vec<_>>>()?
            .into_py_any(py),
        (FieldDesc::UnionArray { variants: to, .. }, _, PvField::VariantArray(items)) => items
            .iter()
            .map(|it| match it {
                Some(v) => into_union(py, to, None, v.desc.as_ref(), &v.value),
                None => Ok(py.None()),
            })
            .collect::<PyResult<Vec<_>>>()?
            .into_py_any(py),
        _ => field_to_py(py, from, field),
    }
}

fn selected_to_py(
    py: Python<'_>,
    to: &[(String, FieldDesc)],
    from: &[(String, FieldDesc)],
    selector: i32,
    value: &PvField,
) -> PyResult<Py<PyAny>> {
    let member = usize::try_from(selector).ok().and_then(|i| from.get(i));
    let name = member.map(|(name, _)| name.as_str());
    into_union(py, to, name, member.map(|(_, d)| d), value)
}

/// `value` of type `from`, held by a member `name` or by a variant, with the
/// name of the member of `to` that takes it.
fn into_union(
    py: Python<'_>,
    to: &[(String, FieldDesc)],
    name: Option<&str>,
    from: Option<&FieldDesc>,
    value: &PvField,
) -> PyResult<Py<PyAny>> {
    let Some(from) = from else {
        return Ok(py.None());
    };
    let (name, to) = &to[member_for(to, name, from)?];
    (name, member_to_py(py, to, from, value)?).into_py_any(py)
}

/// The member of a union for a value of type `from`: one of that type, else
/// one that holds every value of it; of several the one called `name`, else
/// the first.
fn member_for(
    members: &[(String, FieldDesc)],
    name: Option<&str>,
    from: &FieldDesc,
) -> PyResult<usize> {
    let find = |fits: fn(&FieldDesc, &FieldDesc) -> bool| {
        let fitting = || {
            members
                .iter()
                .enumerate()
                .filter(|(_, (_, d))| fits(d, from))
        };
        fitting()
            .find(|(_, (n, _))| Some(n.as_str()) == name)
            .or_else(|| fitting().next())
            .map(|(i, _)| i)
    };
    find(|to, from| to == from)
        .or_else(|| find(holds))
        .ok_or_else(|| {
            PyValueError::new_err(
                "no union member has the type of the value or a wider one; \
                 select one with (name, value)",
            )
        })
}

/// Whether a field of type `to` holds every value of type `from`. What a
/// union holds is looked at when it is copied, by its own `member_for`.
fn holds(to: &FieldDesc, from: &FieldDesc) -> bool {
    use FieldDesc::*;
    match (to, from) {
        (Scalar(to), Scalar(from)) | (ScalarArray(to), ScalarArray(from)) => {
            holds_scalar(*to, *from)
        }
        (Structure { fields: to, .. }, Structure { fields, .. })
        | (StructureArray { fields: to, .. }, StructureArray { fields, .. }) => fields
            .iter()
            .all(|(name, from)| to.iter().any(|(n, to)| n == name && holds(to, from))),
        (Union { .. }, Union { .. } | Variant)
        | (UnionArray { .. }, UnionArray { .. } | VariantArray) => true,
        _ => to == from,
    }
}

fn holds_scalar(to: ScalarType, from: ScalarType) -> bool {
    use ScalarType::*;
    /// The bits of an integer without its sign, and whether it has one.
    fn integer(st: ScalarType) -> Option<(u32, bool)> {
        Some(match st {
            Byte => (7, true),
            UByte => (8, false),
            Short => (15, true),
            UShort => (16, false),
            Int => (31, true),
            UInt => (32, false),
            Long => (63, true),
            ULong => (64, false),
            _ => return None,
        })
    }
    match (integer(from), to) {
        (None, _) => to == from || (to, from) == (Double, Float),
        (Some((bits, _)), Float) => bits <= f32::MANTISSA_DIGITS,
        (Some((bits, _)), Double) => bits <= f64::MANTISSA_DIGITS,
        (Some((bits, signed)), _) => {
            integer(to).is_some_and(|(room, sign)| room >= bits && (sign || !signed))
        }
    }
}

/// A structure read from a Value.
struct Source<'s> {
    desc: &'s FieldDesc,
    value: &'s PvField,
    bit: usize,
    marks: &'s BitSet,
    /// It is marked itself, or a structure that holds it is.
    whole: bool,
}

/// `convert` for a structure read from a Value: what is marked there.
fn convert_members<'a>(
    py: Python<'_>,
    desc: &'a FieldDesc,
    names: &[&'a str],
    bit: usize,
    from: Source<'_>,
    changes: &mut Vec<Change<'a>>,
) -> PyResult<()> {
    let PvField::Structure(value) = from.value else {
        return Err(PyTypeError::new_err("not a structure"));
    };
    let members = children(desc, bit);
    for (key, d, sbit) in children(from.desc, from.bit) {
        let whole = from.whole || from.marks.get(sbit);
        if !whole && !from.marks.any_in(sbit..sbit + d.total_bits()) {
            continue;
        }
        let Some(v) = value.get_field(key) else {
            continue;
        };
        let (name, cdesc, cbit) = child(&members, key)?;
        let names = [names, &[name]].concat();
        if let (FieldDesc::Structure { .. }, FieldDesc::Structure { .. }) = (cdesc, d) {
            let from = Source {
                desc: d,
                value: v,
                bit: sbit,
                whole,
                ..from
            };
            convert_members(py, cdesc, &names, cbit, from, changes)?;
        } else if cdesc == d {
            changes.push(Change {
                names,
                bit: cbit,
                field: v.clone(),
            });
        } else {
            let obj = member_to_py(py, cdesc, d, v)?.into_bound(py);
            // A bare value is an enum_t's index only if a program gives it.
            if matches!(cdesc, FieldDesc::Structure { .. }) && !obj.is_instance_of::<Value>() {
                return Err(no_structure(&obj));
            }
            convert(py, cdesc, None, &names, cbit, &obj, changes)?;
        }
    }
    Ok(())
}

fn no_structure(obj: &Bound<'_, PyAny>) -> PyErr {
    PyTypeError::new_err(format!(
        "a structure takes a dict or Value, not {}",
        type_name(obj)
    ))
}

/// The index of the choice of an `enum_t` that `obj` names; `None` if `obj` is
/// the index itself, as a number or as text.
fn choice_index(held: Option<&PvField>, obj: &Bound<'_, PyAny>) -> PyResult<Option<usize>> {
    let Some(label) = text(obj)? else {
        return Ok(None);
    };
    let choices: Vec<_> = match held {
        Some(PvField::Structure(s)) => match s.get_field("choices") {
            Some(PvField::ScalarArrayTyped(TypedScalarArray::String(a))) => {
                a.iter().map(|c| c.as_str_lossy()).collect()
            }
            _ => vec![],
        },
        _ => vec![],
    };
    let found = choices.iter().position(|c| *c == label);
    if found.is_none() && ScalarValue::parse(ScalarType::Int, &label).is_err() {
        return Err(PyValueError::new_err(format!(
            "{label:?} is neither an index nor one of the choices {choices:?}"
        )));
    }
    Ok(found)
}

/// Convert `obj` for the field of type `desc` that `names` lead to (bit index
/// `bit`) and that holds `held` into the changes that assign it.
fn convert<'a>(
    py: Python<'_>,
    desc: &'a FieldDesc,
    held: Option<&PvField>,
    names: &[&'a str],
    bit: usize,
    obj: &Bound<'_, PyAny>,
    changes: &mut Vec<Change<'a>>,
) -> PyResult<()> {
    let field = match desc {
        FieldDesc::Scalar(st) => PvField::Scalar(py_to_scalar(obj, *st)?),
        FieldDesc::ScalarArray(st) => PvField::ScalarArrayTyped(py_to_array(py, obj, *st)?),
        FieldDesc::Structure { struct_id, .. } => {
            if let Ok(v) = obj.cast::<Value>() {
                let v = v.get();
                let g = v.lock();
                let (root, field, marks) = (g.desc.clone(), g.field.clone(), g.marks.clone());
                let whole = g.marked_above(&v.prefix);
                drop(g);
                let (desc_from, value) = located(&root, &field, &v.prefix)?;
                let bit_from = root.bit_for_path(&v.prefix).unwrap_or(0);
                let from = Source {
                    desc: desc_from,
                    value,
                    bit: bit_from,
                    marks: &marks,
                    whole: whole || marks.get(bit_from),
                };
                return convert_members(py, desc, names, bit, from, changes);
            }
            let members = children(desc, bit);
            let Ok(dict) = obj.cast::<PyDict>() else {
                if struct_id != "enum_t" {
                    return Err(no_structure(obj));
                }
                let (name, cdesc, cbit) = child(&members, "index")?;
                let index = match choice_index(held, obj)? {
                    Some(index) => index.into_bound_py_any(py)?,
                    None => obj.clone(),
                };
                let names = [names, &[name]].concat();
                return convert(py, cdesc, None, &names, cbit, &index, changes);
            };
            for (k, v) in dict.iter() {
                let key: String = k.extract()?;
                let (name, cdesc, cbit) = child(&members, &key)?;
                let held = match held {
                    Some(PvField::Structure(s)) => s.get_field(name),
                    _ => None,
                };
                let names = [names, &[name]].concat();
                convert(py, cdesc, held, &names, cbit, &v, changes)?;
            }
            return Ok(());
        }
        FieldDesc::StructureArray { struct_id, fields } => {
            let elem = FieldDesc::Structure {
                struct_id: struct_id.clone(),
                fields: fields.clone(),
            };
            let mut items = Vec::new();
            for it in obj.try_iter()? {
                let it = it?;
                if it.is_none() {
                    items.push(None);
                    continue;
                }
                match build(py, &elem, &it)? {
                    PvField::Structure(s) => items.push(Some(s)),
                    _ => unreachable!("a structure descriptor builds a structure"),
                }
            }
            PvField::StructureArray(items)
        }
        FieldDesc::Union { variants, .. } => match build_union(py, variants, held, obj)? {
            Some(union) => union,
            None => return Ok(()),
        },
        FieldDesc::UnionArray { variants, .. } => {
            let mut items = Vec::new();
            for it in obj.try_iter()? {
                let it = it?;
                match build_union(py, variants, None, &it)? {
                    Some(PvField::Union { selector: -1, .. }) => items.push(None),
                    Some(PvField::Union {
                        selector,
                        variant_name,
                        value,
                    }) => items.push(Some(UnionItem {
                        selector,
                        variant_name,
                        value: *value,
                    })),
                    _ => unreachable!("build_union builds a union"),
                }
            }
            PvField::UnionArray(items)
        }
        FieldDesc::Variant => PvField::Variant(Box::new(build_variant(py, obj)?)),
        FieldDesc::VariantArray => {
            let mut items = Vec::new();
            for it in obj.try_iter()? {
                let it = it?;
                if it.is_none() {
                    items.push(None);
                } else {
                    items.push(Some(build_variant(py, &it)?));
                }
            }
            PvField::VariantArray(items)
        }
    };
    changes.push(Change {
        names: names.to_vec(),
        bit,
        field,
    });
    Ok(())
}
