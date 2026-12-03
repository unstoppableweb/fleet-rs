use super::{BigIntValue, CodecError, TypedArrayKind, Value};
use std::fmt::Write as _;

const MIN_VERSION: u32 = 13;
const MAX_VERSION: u32 = 16;
pub(super) const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;
const MAX_DEPTH: usize = 1_024;
const MAX_PRODUCED_NODES: usize = 250_000;
/// Reference expansion stops at the read cap: no more than a message could carry.
const MAX_EXPANDED_BYTES: usize = MAX_MESSAGE_BYTES;
const SPARSE_HOLE_ALLOWANCE: usize = 65_536;

const TAG_VERSION: u8 = 0xff;
const TAG_PADDING: u8 = 0x00;
const TAG_VERIFY_OBJECT_COUNT: u8 = 0x3f;
const TAG_HOLE: u8 = 0x2d;
const TAG_UNDEFINED: u8 = 0x5f;
const TAG_NULL: u8 = 0x30;
const TAG_TRUE: u8 = 0x54;
const TAG_FALSE: u8 = 0x46;
const TAG_INT32: u8 = 0x49;
const TAG_UINT32: u8 = 0x55;
const TAG_DOUBLE: u8 = 0x4e;
const TAG_BIGINT: u8 = 0x5a;
const TAG_UTF8_STRING: u8 = 0x53;
const TAG_ONE_BYTE_STRING: u8 = 0x22;
const TAG_TWO_BYTE_STRING: u8 = 0x63;
const TAG_OBJECT_REFERENCE: u8 = 0x5e;
const TAG_OBJECT: u8 = 0x6f;
const TAG_END_OBJECT: u8 = 0x7b;
const TAG_SPARSE_ARRAY: u8 = 0x61;
const TAG_END_SPARSE_ARRAY: u8 = 0x40;
const TAG_DENSE_ARRAY: u8 = 0x41;
const TAG_END_DENSE_ARRAY: u8 = 0x24;
const TAG_DATE: u8 = 0x44;
const TAG_TRUE_OBJECT: u8 = 0x79;
const TAG_FALSE_OBJECT: u8 = 0x78;
const TAG_NUMBER_OBJECT: u8 = 0x6e;
const TAG_BIGINT_OBJECT: u8 = 0x7a;
const TAG_STRING_OBJECT: u8 = 0x73;
const TAG_REGEXP: u8 = 0x52;
const TAG_MAP: u8 = 0x3b;
const TAG_END_MAP: u8 = 0x3a;
const TAG_SET: u8 = 0x27;
const TAG_END_SET: u8 = 0x2c;
const TAG_ARRAY_BUFFER: u8 = 0x42;
const TAG_RESIZABLE_ARRAY_BUFFER: u8 = 0x7e;
const TAG_ARRAY_BUFFER_VIEW: u8 = 0x56;
const TAG_HOST_OBJECT: u8 = 0x5c;
const TAG_ERROR: u8 = 0x72;

const ERROR_EVAL: u32 = 0x45;
const ERROR_RANGE: u32 = 0x52;
const ERROR_REFERENCE: u32 = 0x46;
const ERROR_SYNTAX: u32 = 0x53;
const ERROR_TYPE: u32 = 0x54;
const ERROR_URI: u32 = 0x55;
const ERROR_MESSAGE: u32 = 0x6d;
const ERROR_CAUSE: u32 = 0x63;
const ERROR_STACK: u32 = 0x73;
const ERROR_END: u32 = 0x2e;

const REGEXP_FLAGS: [(char, u32); 8] = [
    ('d', 128),
    ('g', 1),
    ('i', 2),
    ('m', 4),
    ('s', 32),
    ('u', 16),
    ('v', 256),
    ('y', 8),
];
const REGEXP_LINEAR_FLAG: u32 = 64;
const REGEXP_KNOWN_FLAGS: u32 = 511;

#[derive(Debug)]
enum NodeKind {
    Pending,
    Undefined,
    Null,
    Bool(bool),
    Number(f64),
    String(String),
    Bytes(Vec<u8>),
    Array(Vec<NodeId>),
    ArrayWithProperties {
        items: Vec<NodeId>,
        properties: Vec<(String, NodeId)>,
    },
    Object(Vec<(String, NodeId)>),
    ArrayBuffer {
        bytes: Vec<u8>,
        max_byte_length: Option<usize>,
    },
    TypedArray {
        kind: TypedArrayKind,
        bytes: Vec<u8>,
        byte_offset: usize,
        backing_byte_length: usize,
        max_byte_length: Option<usize>,
        length_tracking: bool,
    },
    Date(f64),
    RegExp {
        source: String,
        flags: String,
    },
    Map(Vec<(NodeId, NodeId)>),
    Set(Vec<NodeId>),
    BigInt(BigIntValue),
    BooleanObject(bool),
    NumberObject(f64),
    StringObject(String),
    BigIntObject(BigIntValue),
    Error {
        name: String,
        message: Option<String>,
        stack: Option<String>,
        cause: Option<NodeId>,
    },
}

type NodeId = usize;

enum ValueWork {
    Parse(usize),
    StepFrame,
    Complete(NodeId),
}

enum MaterializeWork {
    Visit { id: NodeId, depth: usize },
    Build { id: NodeId },
}

enum FrameStep {
    ParseChild(usize),
    Continue,
    Finish,
}

enum ParseTarget {
    ObjectValue(String),
    ArrayItem,
    ArrayIndex(usize),
    ArrayProperty(String),
    MapKey,
    MapValue(NodeId),
    SetItem,
    ErrorCause,
}

enum ParseFrame {
    Object {
        id: NodeId,
        depth: usize,
        entries: Vec<(String, NodeId)>,
        waiting: Option<ParseTarget>,
    },
    Array {
        id: NodeId,
        depth: usize,
        length: usize,
        items: Vec<NodeId>,
        properties: Vec<(String, NodeId)>,
        property_count: usize,
        end_tag: u8,
        waiting: Option<ParseTarget>,
    },
    Map {
        id: NodeId,
        depth: usize,
        entries: Vec<(NodeId, NodeId)>,
        pending_key: Option<NodeId>,
        waiting: Option<ParseTarget>,
    },
    Set {
        id: NodeId,
        depth: usize,
        entries: Vec<NodeId>,
        waiting: Option<ParseTarget>,
    },
    Error {
        id: NodeId,
        depth: usize,
        name: String,
        message: Option<String>,
        stack: Option<String>,
        cause: Option<NodeId>,
        cause_seen: bool,
        waiting: Option<ParseTarget>,
    },
}

#[derive(Debug)]
struct Node {
    kind: NodeKind,
    expanded_nodes: usize,
    expanded_bytes: usize,
}

/// What one decoded node costs beyond its payload bytes: an object entry,
/// the larger of its two forms (an array's `Value`, an object's
/// `(String, Value)`), twice over for a list's growth.
pub(super) const NODE_BYTES: usize = 2 * std::mem::size_of::<(String, Value)>();

pub(super) fn read(bytes: &[u8]) -> Result<Value, CodecError> {
    read_bounded(bytes, usize::MAX).map(|(value, _)| value)
}

/// Reads a value whose retained size (payload bytes plus [`NODE_BYTES`] per
/// node) stays within `max_retained`, checked before anything is
/// materialized, and returns that size.
pub(super) fn read_bounded(
    bytes: &[u8],
    max_retained: usize,
) -> Result<(Value, usize), CodecError> {
    read_reserving(bytes, max_retained, &mut |_| true)
}

/// Parses within `max_retained`, asking `reserve` for memory before each
/// allocation it makes (payload copies, node slots, item lists) and for the
/// retained size before materializing; a refusal is
/// [`CodecError::NodeLimit`].
pub(super) fn read_reserving(
    bytes: &[u8],
    max_retained: usize,
    reserve: &mut dyn FnMut(usize) -> bool,
) -> Result<(Value, usize), CodecError> {
    check_input_size(bytes.len())?;
    let mut reader = Reader {
        bytes,
        offset: 0,
        version: 0,
        references: Vec::new(),
        nodes: Vec::new(),
        produced_nodes: 0,
        expanded_bytes: 0,
        max_retained,
        reserve,
    };
    reader.header()?;
    let root = reader.value(0)?;
    reader.finish()?;
    let retained = retained_bytes(reader.produced_nodes, reader.expanded_bytes)
        .ok_or(CodecError::NodeLimit)?;
    reader.take(retained)?;
    let scratch = materialize_scratch(reader.produced_nodes).ok_or(CodecError::NodeLimit)?;
    reader.take(scratch)?;
    Ok((reader.materialize(root, 0)?, retained))
}

fn retained_bytes(nodes: usize, bytes: usize) -> Option<usize> {
    nodes.checked_mul(NODE_BYTES)?.checked_add(bytes)
}

/// What materializing `nodes` holds beside the retained tree, all of it
/// allocated up front: a work list of one visit per node plus the open
/// builds above it, the values built so far, and one list of child values.
fn materialize_scratch(nodes: usize) -> Option<usize> {
    let work = work_slots(nodes)?.checked_mul(std::mem::size_of::<MaterializeWork>())?;
    let values = nodes.checked_mul(2 * std::mem::size_of::<Value>())?;
    work.checked_add(values)
}

fn work_slots(nodes: usize) -> Option<usize> {
    nodes.checked_mul(2)?.checked_add(1)
}

pub(super) fn check_input_size(length: usize) -> Result<(), CodecError> {
    if length > MAX_MESSAGE_BYTES {
        Err(CodecError::Bounds)
    } else {
        Ok(())
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
    version: u32,
    references: Vec<NodeId>,
    nodes: Vec<Node>,
    produced_nodes: usize,
    expanded_bytes: usize,
    max_retained: usize,
    reserve: &'a mut dyn FnMut(usize) -> bool,
}

impl Reader<'_> {
    /// Asks the caller's budget for `bytes` before allocating them.
    fn take(&mut self, bytes: usize) -> Result<(), CodecError> {
        if (self.reserve)(bytes) {
            Ok(())
        } else {
            Err(CodecError::NodeLimit)
        }
    }

    fn header(&mut self) -> Result<(), CodecError> {
        let marker = self.raw_byte()?;
        if marker != TAG_VERSION {
            return Err(CodecError::UnsupportedVersion(u32::from(marker)));
        }
        self.version = self.varint()?;
        if !(MIN_VERSION..=MAX_VERSION).contains(&self.version) {
            return Err(CodecError::UnsupportedVersion(self.version));
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<(), CodecError> {
        while self.remaining() > 0 {
            if self.raw_byte()? != TAG_PADDING {
                return Err(CodecError::Malformed);
            }
        }
        Ok(())
    }

    fn remaining(&self) -> usize {
        self.bytes.len() - self.offset
    }

    fn need(&self, count: usize) -> Result<(), CodecError> {
        if count > self.remaining() {
            Err(CodecError::Malformed)
        } else {
            Ok(())
        }
    }

    fn raw_byte(&mut self) -> Result<u8, CodecError> {
        self.need(1)?;
        let value = self
            .bytes
            .get(self.offset)
            .copied()
            .ok_or(CodecError::Malformed)?;
        self.offset += 1;
        Ok(value)
    }

    fn varint(&mut self) -> Result<u32, CodecError> {
        let mut value = 0_u32;
        let mut shift = 0_u32;
        for index in 0..5 {
            let byte = self.raw_byte()?;
            let part = u32::from(byte & 0x7f);
            if index == 4 && part > 0x0f {
                return Err(CodecError::Malformed);
            }
            value |= part << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
            shift += 7;
        }
        Err(CodecError::Malformed)
    }

    fn read_tag(&mut self) -> Result<u8, CodecError> {
        loop {
            let tag = self.raw_byte()?;
            if tag != TAG_PADDING {
                return Ok(tag);
            }
        }
    }

    fn peek_tag(&self) -> Option<u8> {
        self.bytes[self.offset..]
            .iter()
            .copied()
            .find(|tag| *tag != TAG_PADDING)
    }

    fn consume_tag(&mut self, expected: u8) -> Result<(), CodecError> {
        if self.read_tag()? == expected {
            Ok(())
        } else {
            Err(CodecError::Malformed)
        }
    }

    fn double(&mut self) -> Result<f64, CodecError> {
        self.need(8)?;
        let end = self.offset + 8;
        let bytes: [u8; 8] = self
            .bytes
            .get(self.offset..end)
            .ok_or(CodecError::Malformed)?
            .try_into()
            .map_err(|_| CodecError::Malformed)?;
        self.offset = end;
        Ok(f64::from_le_bytes(bytes))
    }

    fn slice(&mut self, length: usize) -> Result<Vec<u8>, CodecError> {
        self.need(length)?;
        self.take(length)?;
        let end = self
            .offset
            .checked_add(length)
            .ok_or(CodecError::Malformed)?;
        let source = self
            .bytes
            .get(self.offset..end)
            .ok_or(CodecError::Malformed)?;
        let mut result = Vec::new();
        result
            .try_reserve_exact(length)
            .map_err(|_| CodecError::Bounds)?;
        result.extend_from_slice(source);
        self.offset = end;
        Ok(result)
    }

    fn reserve_node(&mut self, kind: NodeKind) -> Result<NodeId, CodecError> {
        // Twice the slot: a growing list can hold up to twice its length.
        self.take(2 * std::mem::size_of::<Node>())?;
        self.nodes
            .try_reserve(1)
            .map_err(|_| CodecError::NodeLimit)?;
        let id = self.nodes.len();
        self.nodes.push(Node {
            kind,
            expanded_nodes: 0,
            expanded_bytes: 0,
        });
        Ok(id)
    }

    fn reserve_receiver(&mut self) -> Result<NodeId, CodecError> {
        let id = self.reserve_node(NodeKind::Pending)?;
        self.take(2 * std::mem::size_of::<NodeId>())?;
        self.references
            .try_reserve(1)
            .map_err(|_| CodecError::NodeLimit)?;
        self.references.push(id);
        Ok(id)
    }

    fn account(&mut self, nodes: usize, bytes: usize) -> Result<(), CodecError> {
        self.ensure_account(nodes, bytes)?;
        let produced_nodes = self
            .produced_nodes
            .checked_add(nodes)
            .ok_or(CodecError::NodeLimit)?;
        let expanded_bytes = self
            .expanded_bytes
            .checked_add(bytes)
            .ok_or(CodecError::NodeLimit)?;
        self.produced_nodes = produced_nodes;
        self.expanded_bytes = expanded_bytes;
        Ok(())
    }

    fn ensure_account(&self, nodes: usize, bytes: usize) -> Result<(), CodecError> {
        if self
            .produced_nodes
            .checked_add(nodes)
            .is_none_or(|total| total > MAX_PRODUCED_NODES)
            || self
                .expanded_bytes
                .checked_add(bytes)
                .is_none_or(|total| total > MAX_EXPANDED_BYTES)
            || self
                .produced_nodes
                .checked_add(nodes)
                .zip(self.expanded_bytes.checked_add(bytes))
                .and_then(|(nodes, bytes)| retained_bytes(nodes, bytes))
                .is_none_or(|total| total > self.max_retained)
        {
            Err(CodecError::NodeLimit)
        } else {
            Ok(())
        }
    }

    fn leaf(&mut self, kind: NodeKind) -> Result<NodeId, CodecError> {
        let own_bytes = node_own_bytes(&kind)?;
        self.account(1, own_bytes)?;
        let id = self.reserve_node(kind)?;
        let node = self.nodes.get_mut(id).ok_or(CodecError::Malformed)?;
        node.expanded_nodes = 1;
        node.expanded_bytes = own_bytes;
        Ok(id)
    }

    fn finish_receiver(&mut self, id: NodeId, kind: NodeKind) -> Result<NodeId, CodecError> {
        let (child_nodes, child_bytes, own_bytes) = self.metrics(&kind)?;
        let expanded_nodes = child_nodes.checked_add(1).ok_or(CodecError::NodeLimit)?;
        let expanded_bytes = child_bytes
            .checked_add(own_bytes)
            .ok_or(CodecError::NodeLimit)?;
        self.account(1, own_bytes)?;
        let node = self.nodes.get_mut(id).ok_or(CodecError::Malformed)?;
        node.kind = kind;
        node.expanded_nodes = expanded_nodes;
        node.expanded_bytes = expanded_bytes;
        Ok(id)
    }

    fn metrics(&self, kind: &NodeKind) -> Result<(usize, usize, usize), CodecError> {
        let mut child_nodes = 0_usize;
        let mut child_bytes = 0_usize;
        let mut own_bytes = node_own_bytes(kind)?;
        let mut add_child = |id: NodeId| -> Result<(), CodecError> {
            let child = self.nodes.get(id).ok_or(CodecError::Malformed)?;
            if matches!(child.kind, NodeKind::Pending) {
                return Err(CodecError::Cycle);
            }
            child_nodes = child_nodes
                .checked_add(child.expanded_nodes)
                .ok_or(CodecError::NodeLimit)?;
            child_bytes = child_bytes
                .checked_add(child.expanded_bytes)
                .ok_or(CodecError::NodeLimit)?;
            Ok(())
        };
        match kind {
            NodeKind::Array(items) | NodeKind::Set(items) => {
                for item in items {
                    add_child(*item)?;
                }
            }
            NodeKind::ArrayWithProperties { items, properties } => {
                for item in items {
                    add_child(*item)?;
                }
                for (key, value) in properties {
                    own_bytes = own_bytes
                        .checked_add(key.len())
                        .ok_or(CodecError::NodeLimit)?;
                    add_child(*value)?;
                }
            }
            NodeKind::Object(entries) => {
                for (key, value) in entries {
                    own_bytes = own_bytes
                        .checked_add(key.len())
                        .ok_or(CodecError::NodeLimit)?;
                    add_child(*value)?;
                }
            }
            NodeKind::Map(entries) => {
                for (key, value) in entries {
                    add_child(*key)?;
                    add_child(*value)?;
                }
            }
            NodeKind::Error { cause, .. } => {
                if let Some(cause) = cause {
                    add_child(*cause)?;
                }
            }
            NodeKind::Pending => return Err(CodecError::Malformed),
            NodeKind::Undefined
            | NodeKind::Null
            | NodeKind::Bool(_)
            | NodeKind::Number(_)
            | NodeKind::String(_)
            | NodeKind::Bytes(_)
            | NodeKind::ArrayBuffer { .. }
            | NodeKind::TypedArray { .. }
            | NodeKind::Date(_)
            | NodeKind::RegExp { .. }
            | NodeKind::BigInt(_)
            | NodeKind::BooleanObject(_)
            | NodeKind::NumberObject(_)
            | NodeKind::StringObject(_)
            | NodeKind::BigIntObject(_) => {}
        }
        Ok((child_nodes, child_bytes, own_bytes))
    }

    fn value(&mut self, depth: usize) -> Result<NodeId, CodecError> {
        let mut frames = Vec::new();
        let mut work = ValueWork::Parse(depth);
        loop {
            work = match work {
                ValueWork::Parse(depth) => {
                    if depth > MAX_DEPTH {
                        return Err(CodecError::DepthLimit);
                    }
                    let tag = loop {
                        let tag = self.read_tag()?;
                        if tag != TAG_VERIFY_OBJECT_COUNT {
                            break tag;
                        }
                        // This legacy wrapper does not add nesting. Consume it
                        // iteratively so repeated wrappers cannot grow the stack.
                        let _legacy_count = self.varint()?;
                    };
                    match tag {
                        TAG_OBJECT | TAG_DENSE_ARRAY | TAG_SPARSE_ARRAY | TAG_MAP | TAG_SET
                        | TAG_ERROR => {
                            let frame = self.open_frame(tag, depth)?;
                            frames.try_reserve(1).map_err(|_| CodecError::NodeLimit)?;
                            frames.push(frame);
                            ValueWork::StepFrame
                        }
                        _ => ValueWork::Complete(self.value_leaf(tag, depth)?),
                    }
                }
                ValueWork::StepFrame => {
                    let frame = frames.last_mut().ok_or(CodecError::Malformed)?;
                    match frame.next_step(self)? {
                        FrameStep::ParseChild(depth) => ValueWork::Parse(depth),
                        FrameStep::Continue => ValueWork::StepFrame,
                        FrameStep::Finish => {
                            let frame = frames.pop().ok_or(CodecError::Malformed)?;
                            ValueWork::Complete(frame.finish(self)?)
                        }
                    }
                }
                ValueWork::Complete(id) => {
                    let id = self.with_native_view(id)?;
                    if let Some(frame) = frames.last_mut() {
                        // Every child takes a list entry (twice, for growth);
                        // a reference adds one without creating a node.
                        self.take(2 * std::mem::size_of::<(String, NodeId)>())?;
                        frame.accept(id)?;
                        ValueWork::StepFrame
                    } else {
                        return Ok(id);
                    }
                }
            };
        }
    }

    fn value_leaf(&mut self, tag: u8, depth: usize) -> Result<NodeId, CodecError> {
        match tag {
            TAG_UNDEFINED => self.leaf(NodeKind::Undefined),
            TAG_NULL => self.leaf(NodeKind::Null),
            TAG_TRUE => self.leaf(NodeKind::Bool(true)),
            TAG_FALSE => self.leaf(NodeKind::Bool(false)),
            TAG_INT32 => {
                let zigzag = self.varint()?;
                let decoded = (zigzag >> 1).cast_signed() ^ -(zigzag & 1).cast_signed();
                self.leaf(NodeKind::Number(f64::from(decoded)))
            }
            TAG_UINT32 => {
                let number = f64::from(self.varint()?);
                self.leaf(NodeKind::Number(number))
            }
            TAG_DOUBLE => {
                let number = self.double()?;
                self.leaf(NodeKind::Number(number))
            }
            TAG_BIGINT => {
                let bigint = self.bigint_contents()?;
                self.leaf(NodeKind::BigInt(bigint))
            }
            TAG_UTF8_STRING | TAG_ONE_BYTE_STRING | TAG_TWO_BYTE_STRING => {
                let string = self.string_contents(tag)?;
                self.leaf(NodeKind::String(string))
            }
            TAG_OBJECT_REFERENCE => self.object_reference(),
            TAG_DATE => {
                let id = self.reserve_receiver()?;
                let date = self.double()?;
                self.finish_receiver(id, NodeKind::Date(date))
            }
            TAG_TRUE_OBJECT | TAG_FALSE_OBJECT => {
                let id = self.reserve_receiver()?;
                self.finish_receiver(id, NodeKind::BooleanObject(tag == TAG_TRUE_OBJECT))
            }
            TAG_NUMBER_OBJECT => {
                let id = self.reserve_receiver()?;
                let number = self.double()?;
                self.finish_receiver(id, NodeKind::NumberObject(number))
            }
            TAG_BIGINT_OBJECT => {
                let id = self.reserve_receiver()?;
                let bigint = self.bigint_contents()?;
                self.finish_receiver(id, NodeKind::BigIntObject(bigint))
            }
            TAG_STRING_OBJECT => {
                let id = self.reserve_receiver()?;
                let string = self.string_value(depth + 1)?;
                self.finish_receiver(id, NodeKind::StringObject(string))
            }
            TAG_REGEXP => self.regexp(depth),
            TAG_ARRAY_BUFFER => self.array_buffer(false),
            TAG_RESIZABLE_ARRAY_BUFFER => self.array_buffer(true),
            TAG_HOST_OBJECT => self.host_object(),
            TAG_HOLE | TAG_ARRAY_BUFFER_VIEW => Err(CodecError::Malformed),
            _ => Err(CodecError::UnsupportedTag(tag)),
        }
    }

    fn open_frame(&mut self, tag: u8, depth: usize) -> Result<ParseFrame, CodecError> {
        let id = self.reserve_receiver()?;
        match tag {
            TAG_OBJECT => Ok(ParseFrame::Object {
                id,
                depth,
                entries: Vec::new(),
                waiting: None,
            }),
            TAG_DENSE_ARRAY | TAG_SPARSE_ARRAY => {
                let length = usize::try_from(self.varint()?).map_err(|_| CodecError::Malformed)?;
                if tag == TAG_DENSE_ARRAY {
                    self.need(length)?;
                } else if length > self.remaining().saturating_add(SPARSE_HOLE_ALLOWANCE) {
                    return Err(CodecError::Malformed);
                }
                self.ensure_minimum_nodes(length.checked_add(1).ok_or(CodecError::NodeLimit)?)?;
                let mut items = Vec::new();
                items
                    .try_reserve_exact(length)
                    .map_err(|_| CodecError::NodeLimit)?;
                if tag == TAG_SPARSE_ARRAY {
                    for _ in 0..length {
                        items.push(self.leaf(NodeKind::Undefined)?);
                    }
                }
                Ok(ParseFrame::Array {
                    id,
                    depth,
                    length,
                    items,
                    properties: Vec::new(),
                    property_count: 0,
                    end_tag: if tag == TAG_DENSE_ARRAY {
                        TAG_END_DENSE_ARRAY
                    } else {
                        TAG_END_SPARSE_ARRAY
                    },
                    waiting: None,
                })
            }
            TAG_MAP => Ok(ParseFrame::Map {
                id,
                depth,
                entries: Vec::new(),
                pending_key: None,
                waiting: None,
            }),
            TAG_SET => Ok(ParseFrame::Set {
                id,
                depth,
                entries: Vec::new(),
                waiting: None,
            }),
            TAG_ERROR => Ok(ParseFrame::Error {
                id,
                depth,
                name: "Error".to_owned(),
                message: None,
                stack: None,
                cause: None,
                cause_seen: false,
                waiting: None,
            }),
            _ => Err(CodecError::Malformed),
        }
    }

    fn with_native_view(&mut self, id: NodeId) -> Result<NodeId, CodecError> {
        if self.is_array_buffer(id)? && self.peek_tag() == Some(TAG_ARRAY_BUFFER_VIEW) {
            self.consume_tag(TAG_ARRAY_BUFFER_VIEW)?;
            self.native_view(id)
        } else {
            Ok(id)
        }
    }

    fn object_reference(&mut self) -> Result<NodeId, CodecError> {
        let reference = usize::try_from(self.varint()?).map_err(|_| CodecError::Malformed)?;
        let id = self
            .references
            .get(reference)
            .copied()
            .ok_or(CodecError::Malformed)?;
        let node = self.nodes.get(id).ok_or(CodecError::Malformed)?;
        if matches!(node.kind, NodeKind::Pending) {
            return Err(CodecError::Cycle);
        }
        self.account(node.expanded_nodes, node.expanded_bytes)?;
        Ok(id)
    }

    fn property_key(&mut self, depth: usize) -> Result<String, CodecError> {
        if depth > MAX_DEPTH {
            return Err(CodecError::DepthLimit);
        }
        loop {
            let tag = self.read_tag()?;
            if tag == TAG_VERIFY_OBJECT_COUNT {
                let _legacy_count = self.varint()?;
                continue;
            }
            return match tag {
                TAG_UTF8_STRING | TAG_ONE_BYTE_STRING | TAG_TWO_BYTE_STRING => {
                    self.string_contents(tag)
                }
                TAG_INT32 | TAG_UINT32 | TAG_DOUBLE => {
                    let value = self.number_contents(tag)?;
                    Ok(js_number_to_string(value))
                }
                _ => Err(CodecError::Malformed),
            };
        }
    }

    fn number_contents(&mut self, tag: u8) -> Result<f64, CodecError> {
        match tag {
            TAG_INT32 => {
                let zigzag = self.varint()?;
                let decoded = (zigzag >> 1).cast_signed() ^ -(zigzag & 1).cast_signed();
                Ok(f64::from(decoded))
            }
            TAG_UINT32 => Ok(f64::from(self.varint()?)),
            TAG_DOUBLE => self.double(),
            _ => Err(CodecError::Malformed),
        }
    }

    fn regexp(&mut self, depth: usize) -> Result<NodeId, CodecError> {
        let id = self.reserve_receiver()?;
        let source = self.string_value(depth + 1)?;
        let bits = self.varint()?;
        if bits & !REGEXP_KNOWN_FLAGS != 0 || bits & REGEXP_LINEAR_FLAG != 0 {
            return Err(CodecError::UnsupportedTag(TAG_REGEXP));
        }
        if bits & 16 != 0 && bits & 256 != 0 {
            return Err(CodecError::Malformed);
        }
        let flags = REGEXP_FLAGS
            .iter()
            .filter_map(|(flag, bit)| (bits & bit != 0).then_some(*flag))
            .collect();
        self.finish_receiver(id, NodeKind::RegExp { source, flags })
    }

    fn string_value(&mut self, depth: usize) -> Result<String, CodecError> {
        if depth > MAX_DEPTH {
            return Err(CodecError::DepthLimit);
        }
        loop {
            let tag = self.read_tag()?;
            if tag == TAG_VERIFY_OBJECT_COUNT {
                let _legacy_count = self.varint()?;
                continue;
            }
            return match tag {
                TAG_UTF8_STRING | TAG_ONE_BYTE_STRING | TAG_TWO_BYTE_STRING => {
                    self.string_contents(tag)
                }
                _ => Err(CodecError::Malformed),
            };
        }
    }

    fn string_contents(&mut self, tag: u8) -> Result<String, CodecError> {
        let length = usize::try_from(self.varint()?).map_err(|_| CodecError::Malformed)?;
        self.need(length)?;
        if tag == TAG_TWO_BYTE_STRING && length % 2 != 0 {
            return Err(CodecError::Malformed);
        }
        let end = self
            .offset
            .checked_add(length)
            .ok_or(CodecError::Malformed)?;
        let input = self.bytes;
        let bytes = input.get(self.offset..end).ok_or(CodecError::Malformed)?;
        self.offset = end;
        let units = || {
            bytes
                .as_chunks::<2>()
                .0
                .iter()
                .map(|pair| u16::from_le_bytes(*pair))
        };
        // Reserve the exact UTF-8 size before allocating the string.
        let utf8_length = match tag {
            TAG_UTF8_STRING => bytes
                .utf8_chunks()
                .map(|chunk| {
                    let replaced = if chunk.invalid().is_empty() { 0 } else { 3 };
                    chunk.valid().len() + replaced
                })
                .sum(),
            TAG_ONE_BYTE_STRING => bytes.len() + bytes.iter().filter(|&&byte| byte >= 0x80).count(),
            TAG_TWO_BYTE_STRING => char::decode_utf16(units())
                .map(|character| character.map_or(3, char::len_utf8))
                .sum(),
            _ => return Err(CodecError::Malformed),
        };
        self.take(utf8_length)?;
        let mut string = String::new();
        string
            .try_reserve_exact(utf8_length)
            .map_err(|_| CodecError::Bounds)?;
        match tag {
            // Straight into the reserved string: no second, uncharged copy.
            TAG_UTF8_STRING => {
                for chunk in bytes.utf8_chunks() {
                    string.push_str(chunk.valid());
                    if !chunk.invalid().is_empty() {
                        string.push(char::REPLACEMENT_CHARACTER);
                    }
                }
            }
            TAG_ONE_BYTE_STRING => string.extend(bytes.iter().map(|&byte| char::from(byte))),
            _ => string.extend(
                char::decode_utf16(units())
                    .map(|character| character.unwrap_or(char::REPLACEMENT_CHARACTER)),
            ),
        }
        Ok(string)
    }

    fn bigint_contents(&mut self) -> Result<BigIntValue, CodecError> {
        let bitfield = self.varint()?;
        let byte_length = usize::try_from(bitfield >> 1).map_err(|_| CodecError::Malformed)?;
        if byte_length % 8 != 0 {
            return Err(CodecError::Malformed);
        }
        let mut magnitude_le = self.slice(byte_length)?;
        while magnitude_le.last() == Some(&0) {
            magnitude_le.pop();
        }
        let negative = bitfield & 1 != 0 && !magnitude_le.is_empty();
        Ok(BigIntValue {
            negative,
            magnitude_le,
        })
    }

    fn array_buffer(&mut self, resizable: bool) -> Result<NodeId, CodecError> {
        let id = self.reserve_receiver()?;
        let byte_length = usize::try_from(self.varint()?).map_err(|_| CodecError::Malformed)?;
        let max_byte_length = if resizable {
            Some(usize::try_from(self.varint()?).map_err(|_| CodecError::Malformed)?)
        } else {
            None
        };
        if max_byte_length.is_some_and(|maximum| maximum < byte_length) {
            return Err(CodecError::Malformed);
        }
        if max_byte_length.is_some_and(|maximum| maximum > MAX_MESSAGE_BYTES) {
            return Err(CodecError::Bounds);
        }
        let bytes = self.slice(byte_length)?;
        self.finish_receiver(
            id,
            NodeKind::ArrayBuffer {
                bytes,
                max_byte_length,
            },
        )
    }

    fn host_object(&mut self) -> Result<NodeId, CodecError> {
        let id = self.reserve_receiver()?;
        let index = self.varint()?;
        let byte_length = usize::try_from(self.varint()?).map_err(|_| CodecError::Malformed)?;
        let kind = match index {
            0 => Some(TypedArrayKind::Int8),
            1 | 2 | 10 => None,
            3 => Some(TypedArrayKind::Int16),
            4 => Some(TypedArrayKind::Uint16),
            5 => Some(TypedArrayKind::Int32),
            6 => Some(TypedArrayKind::Uint32),
            7 => Some(TypedArrayKind::Float32),
            8 => Some(TypedArrayKind::Float64),
            9 => Some(TypedArrayKind::DataView),
            11 => Some(TypedArrayKind::BigInt64),
            12 => Some(TypedArrayKind::BigUint64),
            13 => Some(TypedArrayKind::Float16),
            _ => return Err(CodecError::UnsupportedTag(TAG_HOST_OBJECT)),
        };
        if let Some(kind) = kind {
            let width = typed_array_width(kind);
            if byte_length % width != 0 {
                return Err(CodecError::Malformed);
            }
        }
        let bytes = self.slice(byte_length)?;
        let node_kind = if let Some(kind) = kind {
            NodeKind::TypedArray {
                kind,
                backing_byte_length: byte_length,
                byte_offset: 0,
                max_byte_length: None,
                length_tracking: false,
                bytes,
            }
        } else {
            NodeKind::Bytes(bytes)
        };
        self.finish_receiver(id, node_kind)
    }

    fn native_view(&mut self, buffer_id: NodeId) -> Result<NodeId, CodecError> {
        let id = self.reserve_receiver()?;
        let subtag = self.varint()?;
        let byte_offset = usize::try_from(self.varint()?).map_err(|_| CodecError::Malformed)?;
        let byte_length = usize::try_from(self.varint()?).map_err(|_| CodecError::Malformed)?;
        let flags = if self.version >= 14 {
            self.varint()?
        } else {
            0
        };
        let kind =
            native_view_kind(subtag).ok_or(CodecError::UnsupportedTag(TAG_ARRAY_BUFFER_VIEW))?;
        if flags & !3 != 0 {
            return Err(CodecError::Malformed);
        }
        self.take(byte_length)?;
        let (backing, max_byte_length) = match self.nodes.get(buffer_id).map(|node| &node.kind) {
            Some(NodeKind::ArrayBuffer {
                bytes,
                max_byte_length,
            }) => (bytes, *max_byte_length),
            _ => return Err(CodecError::Malformed),
        };
        let end = byte_offset
            .checked_add(byte_length)
            .ok_or(CodecError::Malformed)?;
        let width = typed_array_width(kind);
        if end > backing.len() || byte_offset % width != 0 || byte_length % width != 0 {
            return Err(CodecError::Malformed);
        }
        let backed_by_resizable = flags & 2 != 0;
        if backed_by_resizable != max_byte_length.is_some()
            || (flags & 1 != 0 && !backed_by_resizable)
        {
            return Err(CodecError::Malformed);
        }
        self.ensure_account(1, byte_length)?;
        let backing_byte_length = backing.len();
        let source = backing.get(byte_offset..end).ok_or(CodecError::Malformed)?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(byte_length)
            .map_err(|_| CodecError::Bounds)?;
        bytes.extend_from_slice(source);
        self.finish_receiver(
            id,
            NodeKind::TypedArray {
                kind,
                bytes,
                byte_offset,
                backing_byte_length,
                max_byte_length,
                length_tracking: flags & 1 != 0,
            },
        )
    }

    fn is_array_buffer(&self, id: NodeId) -> Result<bool, CodecError> {
        self.nodes
            .get(id)
            .map(|node| matches!(node.kind, NodeKind::ArrayBuffer { .. }))
            .ok_or(CodecError::Malformed)
    }

    /// Checks the node bound for `count` more nodes and reserves the list
    /// that will hold them.
    fn ensure_minimum_nodes(&mut self, count: usize) -> Result<(), CodecError> {
        if self
            .produced_nodes
            .checked_add(count)
            .is_none_or(|total| total > MAX_PRODUCED_NODES)
        {
            return Err(CodecError::NodeLimit);
        }
        self.take(count.saturating_mul(std::mem::size_of::<NodeId>()))
    }

    fn materialize(&self, id: NodeId, depth: usize) -> Result<Value, CodecError> {
        // Sized as `materialize_scratch` reserved, so neither list regrows.
        let mut work = Vec::new();
        work.try_reserve_exact(work_slots(self.produced_nodes).ok_or(CodecError::NodeLimit)?)
            .map_err(|_| CodecError::NodeLimit)?;
        work.push(MaterializeWork::Visit { id, depth });
        let mut values = Vec::new();
        values
            .try_reserve_exact(self.produced_nodes)
            .map_err(|_| CodecError::NodeLimit)?;
        while let Some(task) = work.pop() {
            match task {
                MaterializeWork::Visit { id, depth } => {
                    if depth > MAX_DEPTH {
                        return Err(CodecError::DepthLimit);
                    }
                    let node = self.nodes.get(id).ok_or(CodecError::Malformed)?;
                    match &node.kind {
                        NodeKind::Pending => return Err(CodecError::Cycle),
                        NodeKind::Array(items) | NodeKind::Set(items) => schedule_materialize(
                            &mut work,
                            id,
                            depth + 1,
                            items.len(),
                            items.iter().rev().copied(),
                        )?,
                        NodeKind::ArrayWithProperties { items, properties } => {
                            let count = items
                                .len()
                                .checked_add(properties.len())
                                .ok_or(CodecError::NodeLimit)?;
                            let children = properties
                                .iter()
                                .rev()
                                .map(|(_, value)| *value)
                                .chain(items.iter().rev().copied());
                            schedule_materialize(&mut work, id, depth + 1, count, children)?;
                        }
                        NodeKind::Object(entries) => schedule_materialize(
                            &mut work,
                            id,
                            depth + 1,
                            entries.len(),
                            entries.iter().rev().map(|(_, value)| *value),
                        )?,
                        NodeKind::Map(entries) => {
                            let count =
                                entries.len().checked_mul(2).ok_or(CodecError::NodeLimit)?;
                            work.try_reserve(count.checked_add(1).ok_or(CodecError::NodeLimit)?)
                                .map_err(|_| CodecError::NodeLimit)?;
                            work.push(MaterializeWork::Build { id });
                            for (key, value) in entries.iter().rev() {
                                work.push(MaterializeWork::Visit {
                                    id: *value,
                                    depth: depth + 1,
                                });
                                work.push(MaterializeWork::Visit {
                                    id: *key,
                                    depth: depth + 1,
                                });
                            }
                        }
                        NodeKind::Error {
                            cause: Some(cause), ..
                        } => {
                            schedule_materialize(
                                &mut work,
                                id,
                                depth + 1,
                                1,
                                std::iter::once(*cause),
                            )?;
                        }
                        NodeKind::Undefined => push_materialized(&mut values, Value::Undefined)?,
                        NodeKind::Null => push_materialized(&mut values, Value::Null)?,
                        NodeKind::Bool(value) => {
                            push_materialized(&mut values, Value::Bool(*value))?;
                        }
                        NodeKind::Number(value) => {
                            push_materialized(&mut values, Value::Number(*value))?;
                        }
                        NodeKind::String(value) => {
                            push_materialized(&mut values, Value::String(value.clone()))?;
                        }
                        NodeKind::Bytes(value) => {
                            push_materialized(&mut values, Value::Bytes(value.clone()))?;
                        }
                        NodeKind::ArrayBuffer {
                            bytes,
                            max_byte_length,
                        } => push_materialized(
                            &mut values,
                            Value::ArrayBuffer {
                                bytes: bytes.clone(),
                                max_byte_length: *max_byte_length,
                            },
                        )?,
                        NodeKind::TypedArray {
                            kind,
                            bytes,
                            byte_offset,
                            backing_byte_length,
                            max_byte_length,
                            length_tracking,
                        } => push_materialized(
                            &mut values,
                            Value::TypedArray {
                                kind: *kind,
                                bytes: bytes.clone(),
                                byte_offset: *byte_offset,
                                backing_byte_length: *backing_byte_length,
                                max_byte_length: *max_byte_length,
                                length_tracking: *length_tracking,
                            },
                        )?,
                        NodeKind::Date(value) => {
                            push_materialized(&mut values, Value::Date(*value))?;
                        }
                        NodeKind::RegExp { source, flags } => push_materialized(
                            &mut values,
                            Value::RegExp {
                                source: source.clone(),
                                flags: flags.clone(),
                            },
                        )?,
                        NodeKind::BigInt(value) => {
                            push_materialized(&mut values, Value::BigInt(value.clone()))?;
                        }
                        NodeKind::BooleanObject(value) => {
                            push_materialized(&mut values, Value::BooleanObject(*value))?;
                        }
                        NodeKind::NumberObject(value) => {
                            push_materialized(&mut values, Value::NumberObject(*value))?;
                        }
                        NodeKind::StringObject(value) => {
                            push_materialized(&mut values, Value::StringObject(value.clone()))?;
                        }
                        NodeKind::BigIntObject(value) => {
                            push_materialized(&mut values, Value::BigIntObject(value.clone()))?;
                        }
                        NodeKind::Error {
                            name,
                            message,
                            stack,
                            cause: None,
                        } => push_materialized(
                            &mut values,
                            Value::Error {
                                name: name.clone(),
                                message: message.clone(),
                                stack: stack.clone(),
                                cause: None,
                            },
                        )?,
                    }
                }
                MaterializeWork::Build { id } => {
                    let node = self.nodes.get(id).ok_or(CodecError::Malformed)?;
                    match &node.kind {
                        NodeKind::Array(items) => {
                            let children = take_materialized(&mut values, items.len())?;
                            push_materialized(&mut values, Value::Array(children))?;
                        }
                        NodeKind::ArrayWithProperties { items, properties } => {
                            let count = items
                                .len()
                                .checked_add(properties.len())
                                .ok_or(CodecError::NodeLimit)?;
                            let mut children = take_materialized(&mut values, count)?;
                            let property_values = children.split_off(items.len());
                            let mut named = Vec::new();
                            named
                                .try_reserve_exact(properties.len())
                                .map_err(|_| CodecError::NodeLimit)?;
                            for ((key, _), value) in properties.iter().zip(property_values) {
                                named.push((key.clone(), value));
                            }
                            push_materialized(
                                &mut values,
                                Value::ArrayWithProperties {
                                    items: children,
                                    properties: named,
                                },
                            )?;
                        }
                        NodeKind::Object(entries) => {
                            let child_values = take_materialized(&mut values, entries.len())?;
                            let mut output = Vec::new();
                            output
                                .try_reserve_exact(entries.len())
                                .map_err(|_| CodecError::NodeLimit)?;
                            for ((key, _), value) in entries.iter().zip(child_values) {
                                output.push((key.clone(), value));
                            }
                            push_materialized(&mut values, Value::Object(output))?;
                        }
                        NodeKind::Map(entries) => {
                            let count =
                                entries.len().checked_mul(2).ok_or(CodecError::NodeLimit)?;
                            let child_values = take_materialized(&mut values, count)?;
                            let mut output = Vec::new();
                            output
                                .try_reserve_exact(entries.len())
                                .map_err(|_| CodecError::NodeLimit)?;
                            let mut child_values = child_values.into_iter();
                            for _ in entries {
                                let key = child_values.next().ok_or(CodecError::Malformed)?;
                                let value = child_values.next().ok_or(CodecError::Malformed)?;
                                output.push((key, value));
                            }
                            push_materialized(&mut values, Value::Map(output))?;
                        }
                        NodeKind::Set(items) => {
                            let children = take_materialized(&mut values, items.len())?;
                            push_materialized(&mut values, Value::Set(children))?;
                        }
                        NodeKind::Error {
                            name,
                            message,
                            stack,
                            cause,
                        } => {
                            let cause = if cause.is_some() {
                                let mut causes = take_materialized(&mut values, 1)?;
                                Some(Box::new(causes.pop().ok_or(CodecError::Malformed)?))
                            } else {
                                None
                            };
                            push_materialized(
                                &mut values,
                                Value::Error {
                                    name: name.clone(),
                                    message: message.clone(),
                                    stack: stack.clone(),
                                    cause,
                                },
                            )?;
                        }
                        _ => return Err(CodecError::Malformed),
                    }
                }
            }
        }
        if values.len() != 1 {
            return Err(CodecError::Malformed);
        }
        values.pop().ok_or(CodecError::Malformed)
    }
}

fn schedule_materialize(
    work: &mut Vec<MaterializeWork>,
    id: NodeId,
    child_depth: usize,
    child_count: usize,
    children_reverse: impl Iterator<Item = NodeId>,
) -> Result<(), CodecError> {
    work.try_reserve(child_count.checked_add(1).ok_or(CodecError::NodeLimit)?)
        .map_err(|_| CodecError::NodeLimit)?;
    work.push(MaterializeWork::Build { id });
    for child in children_reverse {
        work.push(MaterializeWork::Visit {
            id: child,
            depth: child_depth,
        });
    }
    Ok(())
}

fn push_materialized(values: &mut Vec<Value>, value: Value) -> Result<(), CodecError> {
    values.try_reserve(1).map_err(|_| CodecError::NodeLimit)?;
    values.push(value);
    Ok(())
}

fn take_materialized(values: &mut Vec<Value>, count: usize) -> Result<Vec<Value>, CodecError> {
    let start = values
        .len()
        .checked_sub(count)
        .ok_or(CodecError::Malformed)?;
    let mut children = Vec::new();
    children
        .try_reserve_exact(count)
        .map_err(|_| CodecError::NodeLimit)?;
    children.extend(values.drain(start..));
    Ok(children)
}

impl ParseFrame {
    fn next_step(&mut self, reader: &mut Reader<'_>) -> Result<FrameStep, CodecError> {
        match self {
            Self::Object {
                depth,
                entries,
                waiting,
                ..
            } => {
                if waiting.is_some() {
                    return Err(CodecError::Malformed);
                }
                let child_depth = depth.saturating_add(1);
                match reader.peek_tag() {
                    Some(TAG_END_OBJECT) => {
                        reader.consume_tag(TAG_END_OBJECT)?;
                        let count =
                            usize::try_from(reader.varint()?).map_err(|_| CodecError::Malformed)?;
                        if count != entries.len() {
                            return Err(CodecError::Malformed);
                        }
                        Ok(FrameStep::Finish)
                    }
                    Some(_) => {
                        let key = reader.property_key(child_depth)?;
                        *waiting = Some(ParseTarget::ObjectValue(key));
                        Ok(FrameStep::ParseChild(child_depth))
                    }
                    None => Err(CodecError::Malformed),
                }
            }
            Self::Array {
                depth,
                length,
                items,
                property_count,
                end_tag,
                waiting,
                ..
            } => {
                if waiting.is_some() {
                    return Err(CodecError::Malformed);
                }
                let child_depth = depth.saturating_add(1);
                if items.len() < *length {
                    if *end_tag == TAG_END_DENSE_ARRAY && reader.peek_tag() == Some(TAG_HOLE) {
                        reader.consume_tag(TAG_HOLE)?;
                        items.push(reader.leaf(NodeKind::Undefined)?);
                        return Ok(FrameStep::Continue);
                    }
                    *waiting = Some(ParseTarget::ArrayItem);
                    return Ok(FrameStep::ParseChild(child_depth));
                }
                match reader.peek_tag() {
                    Some(tag) if tag == *end_tag => {
                        reader.consume_tag(*end_tag)?;
                        let declared_properties =
                            usize::try_from(reader.varint()?).map_err(|_| CodecError::Malformed)?;
                        let declared_length =
                            usize::try_from(reader.varint()?).map_err(|_| CodecError::Malformed)?;
                        if declared_properties != *property_count || declared_length != *length {
                            return Err(CodecError::Malformed);
                        }
                        Ok(FrameStep::Finish)
                    }
                    Some(_) => {
                        let key = reader.property_key(child_depth)?;
                        let target = if let Some(index) = array_index(&key) {
                            ParseTarget::ArrayIndex(
                                usize::try_from(index).map_err(|_| CodecError::Malformed)?,
                            )
                        } else {
                            ParseTarget::ArrayProperty(key)
                        };
                        *waiting = Some(target);
                        Ok(FrameStep::ParseChild(child_depth))
                    }
                    None => Err(CodecError::Malformed),
                }
            }
            Self::Map {
                depth,
                entries,
                pending_key,
                waiting,
                ..
            } => {
                if waiting.is_some() {
                    return Err(CodecError::Malformed);
                }
                let child_depth = depth.saturating_add(1);
                if let Some(key) = pending_key.take() {
                    *waiting = Some(ParseTarget::MapValue(key));
                    return Ok(FrameStep::ParseChild(child_depth));
                }
                match reader.peek_tag() {
                    Some(TAG_END_MAP) => {
                        reader.consume_tag(TAG_END_MAP)?;
                        let count =
                            usize::try_from(reader.varint()?).map_err(|_| CodecError::Malformed)?;
                        if count != entries.len().checked_mul(2).ok_or(CodecError::NodeLimit)? {
                            return Err(CodecError::Malformed);
                        }
                        Ok(FrameStep::Finish)
                    }
                    Some(_) => {
                        *waiting = Some(ParseTarget::MapKey);
                        Ok(FrameStep::ParseChild(child_depth))
                    }
                    None => Err(CodecError::Malformed),
                }
            }
            Self::Set {
                depth,
                entries,
                waiting,
                ..
            } => {
                if waiting.is_some() {
                    return Err(CodecError::Malformed);
                }
                let child_depth = depth.saturating_add(1);
                match reader.peek_tag() {
                    Some(TAG_END_SET) => {
                        reader.consume_tag(TAG_END_SET)?;
                        let count =
                            usize::try_from(reader.varint()?).map_err(|_| CodecError::Malformed)?;
                        if count != entries.len() {
                            return Err(CodecError::Malformed);
                        }
                        Ok(FrameStep::Finish)
                    }
                    Some(_) => {
                        *waiting = Some(ParseTarget::SetItem);
                        Ok(FrameStep::ParseChild(child_depth))
                    }
                    None => Err(CodecError::Malformed),
                }
            }
            Self::Error {
                depth,
                name,
                message,
                stack,
                cause_seen,
                waiting,
                ..
            } => {
                if waiting.is_some() {
                    return Err(CodecError::Malformed);
                }
                let child_depth = depth.saturating_add(1);
                loop {
                    let tag = reader.varint()?;
                    match tag {
                        ERROR_END => return Ok(FrameStep::Finish),
                        ERROR_EVAL | ERROR_RANGE | ERROR_REFERENCE | ERROR_SYNTAX | ERROR_TYPE
                        | ERROR_URI => {
                            if *cause_seen {
                                return Err(CodecError::Malformed);
                            }
                            match tag {
                                ERROR_EVAL => "EvalError",
                                ERROR_RANGE => "RangeError",
                                ERROR_REFERENCE => "ReferenceError",
                                ERROR_SYNTAX => "SyntaxError",
                                ERROR_TYPE => "TypeError",
                                ERROR_URI => "URIError",
                                _ => return Err(CodecError::Malformed),
                            }
                            .clone_into(name);
                        }
                        ERROR_MESSAGE => {
                            if *cause_seen {
                                return Err(CodecError::Malformed);
                            }
                            *message = Some(reader.string_value(child_depth)?);
                        }
                        ERROR_STACK => *stack = Some(reader.string_value(child_depth)?),
                        ERROR_CAUSE => {
                            *cause_seen = true;
                            *waiting = Some(ParseTarget::ErrorCause);
                            return Ok(FrameStep::ParseChild(child_depth));
                        }
                        _ => return Err(CodecError::Malformed),
                    }
                }
            }
        }
    }

    fn accept(&mut self, child: NodeId) -> Result<(), CodecError> {
        match self {
            Self::Object {
                entries, waiting, ..
            } => match waiting.take() {
                Some(ParseTarget::ObjectValue(key)) => {
                    entries.try_reserve(1).map_err(|_| CodecError::NodeLimit)?;
                    entries.push((key, child));
                    Ok(())
                }
                _ => Err(CodecError::Malformed),
            },
            Self::Array {
                items,
                properties,
                property_count,
                waiting,
                ..
            } => {
                let is_property = match waiting.take() {
                    Some(ParseTarget::ArrayItem) => {
                        items.push(child);
                        false
                    }
                    Some(ParseTarget::ArrayIndex(index)) => {
                        let slot = items.get_mut(index).ok_or(CodecError::Malformed)?;
                        *slot = child;
                        true
                    }
                    Some(ParseTarget::ArrayProperty(key)) => {
                        if key == "length" {
                            return Err(CodecError::Malformed);
                        }
                        properties
                            .try_reserve(1)
                            .map_err(|_| CodecError::NodeLimit)?;
                        properties.push((key, child));
                        true
                    }
                    _ => return Err(CodecError::Malformed),
                };
                if is_property {
                    *property_count = property_count.checked_add(1).ok_or(CodecError::NodeLimit)?;
                }
                Ok(())
            }
            Self::Map {
                entries,
                pending_key,
                waiting,
                ..
            } => match waiting.take() {
                Some(ParseTarget::MapKey) => {
                    *pending_key = Some(child);
                    Ok(())
                }
                Some(ParseTarget::MapValue(key)) => {
                    entries.try_reserve(1).map_err(|_| CodecError::NodeLimit)?;
                    entries.push((key, child));
                    Ok(())
                }
                _ => Err(CodecError::Malformed),
            },
            Self::Set {
                entries, waiting, ..
            } => match waiting.take() {
                Some(ParseTarget::SetItem) => {
                    entries.try_reserve(1).map_err(|_| CodecError::NodeLimit)?;
                    entries.push(child);
                    Ok(())
                }
                _ => Err(CodecError::Malformed),
            },
            Self::Error { cause, waiting, .. } => match waiting.take() {
                Some(ParseTarget::ErrorCause) => {
                    *cause = Some(child);
                    Ok(())
                }
                _ => Err(CodecError::Malformed),
            },
        }
    }

    fn finish(self, reader: &mut Reader<'_>) -> Result<NodeId, CodecError> {
        match self {
            Self::Object { id, entries, .. } => {
                reader.finish_receiver(id, NodeKind::Object(entries))
            }
            Self::Array {
                id,
                items,
                properties,
                ..
            } => {
                let kind = if properties.is_empty() {
                    NodeKind::Array(items)
                } else {
                    NodeKind::ArrayWithProperties { items, properties }
                };
                reader.finish_receiver(id, kind)
            }
            Self::Map { id, entries, .. } => reader.finish_receiver(id, NodeKind::Map(entries)),
            Self::Set { id, entries, .. } => reader.finish_receiver(id, NodeKind::Set(entries)),
            Self::Error {
                id,
                name,
                message,
                stack,
                cause,
                ..
            } => reader.finish_receiver(
                id,
                NodeKind::Error {
                    name,
                    message,
                    stack,
                    cause,
                },
            ),
        }
    }
}

fn node_own_bytes(kind: &NodeKind) -> Result<usize, CodecError> {
    let sum = |values: &[usize]| {
        values
            .iter()
            .try_fold(0_usize, |total, value| total.checked_add(*value))
    };
    let length = match kind {
        NodeKind::String(value) | NodeKind::StringObject(value) => value.len(),
        NodeKind::Bytes(bytes)
        | NodeKind::ArrayBuffer { bytes, .. }
        | NodeKind::TypedArray { bytes, .. } => bytes.len(),
        NodeKind::RegExp { source, flags } => {
            sum(&[source.len(), flags.len()]).ok_or(CodecError::NodeLimit)?
        }
        NodeKind::BigInt(value) | NodeKind::BigIntObject(value) => value.magnitude_le.len(),
        NodeKind::Error {
            name,
            message,
            stack,
            ..
        } => sum(&[
            name.len(),
            message.as_ref().map_or(0, String::len),
            stack.as_ref().map_or(0, String::len),
        ])
        .ok_or(CodecError::NodeLimit)?,
        NodeKind::Pending
        | NodeKind::Undefined
        | NodeKind::Null
        | NodeKind::Bool(_)
        | NodeKind::Number(_)
        | NodeKind::Array(_)
        | NodeKind::ArrayWithProperties { .. }
        | NodeKind::Object(_)
        | NodeKind::Date(_)
        | NodeKind::Map(_)
        | NodeKind::Set(_)
        | NodeKind::BooleanObject(_)
        | NodeKind::NumberObject(_) => 0,
    };
    Ok(length)
}

fn typed_array_width(kind: TypedArrayKind) -> usize {
    match kind {
        TypedArrayKind::Int8
        | TypedArrayKind::Uint8
        | TypedArrayKind::Uint8Clamped
        | TypedArrayKind::DataView => 1,
        TypedArrayKind::Int16 | TypedArrayKind::Uint16 | TypedArrayKind::Float16 => 2,
        TypedArrayKind::Int32 | TypedArrayKind::Uint32 | TypedArrayKind::Float32 => 4,
        TypedArrayKind::Float64 | TypedArrayKind::BigInt64 | TypedArrayKind::BigUint64 => 8,
    }
}

fn native_view_kind(subtag: u32) -> Option<TypedArrayKind> {
    match subtag {
        0x62 => Some(TypedArrayKind::Int8),
        0x42 => Some(TypedArrayKind::Uint8),
        0x43 => Some(TypedArrayKind::Uint8Clamped),
        0x77 => Some(TypedArrayKind::Int16),
        0x57 => Some(TypedArrayKind::Uint16),
        0x64 => Some(TypedArrayKind::Int32),
        0x44 => Some(TypedArrayKind::Uint32),
        0x68 => Some(TypedArrayKind::Float16),
        0x66 => Some(TypedArrayKind::Float32),
        0x46 => Some(TypedArrayKind::Float64),
        0x71 => Some(TypedArrayKind::BigInt64),
        0x51 => Some(TypedArrayKind::BigUint64),
        0x3f => Some(TypedArrayKind::DataView),
        _ => None,
    }
}

fn array_index(key: &str) -> Option<u32> {
    if key.is_empty()
        || (key.len() > 1 && key.starts_with('0'))
        || !key.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    key.parse::<u32>()
        .ok()
        .filter(|index| *index <= 4_294_967_294)
}

pub(super) fn js_number_to_string(number: f64) -> String {
    if number == 0.0 {
        "0".to_owned()
    } else if number.is_nan() {
        "NaN".to_owned()
    } else if number == f64::INFINITY {
        "Infinity".to_owned()
    } else if number == f64::NEG_INFINITY {
        "-Infinity".to_owned()
    } else {
        let negative = number.is_sign_negative();
        let text = number.abs().to_string();
        let decimal_position = text.find('.').unwrap_or(text.len());
        let mut digits: String = text.chars().filter(char::is_ascii_digit).collect();
        let leading_zeroes = digits.bytes().take_while(|byte| *byte == b'0').count();
        digits.drain(..leading_zeroes);
        let decimal_position = i32::try_from(decimal_position).unwrap_or(i32::MAX);
        let leading_zeroes = i32::try_from(leading_zeroes).unwrap_or(i32::MAX);
        let exponent = decimal_position
            .saturating_sub(leading_zeroes)
            .saturating_sub(1);
        let significant = digits.trim_end_matches('0');
        let significant = if significant.is_empty() {
            "0"
        } else {
            significant
        };
        let mut output = String::with_capacity(text.len() + 8);
        if negative {
            output.push('-');
        }
        if (-6..21).contains(&exponent) {
            let point = exponent + 1;
            if point <= 0 {
                output.push_str("0.");
                let zeroes = usize::try_from(point.unsigned_abs()).unwrap_or_default();
                output.extend(std::iter::repeat_n('0', zeroes));
                output.push_str(significant);
            } else if usize::try_from(point).is_ok_and(|point| point >= significant.len()) {
                output.push_str(significant);
                let point = usize::try_from(point).unwrap_or(significant.len());
                output.extend(std::iter::repeat_n('0', point - significant.len()));
            } else {
                let point = usize::try_from(point).unwrap_or(significant.len());
                output.push_str(&significant[..point]);
                output.push('.');
                output.push_str(&significant[point..]);
            }
        } else {
            output.push(char::from(significant.as_bytes()[0]));
            if significant.len() > 1 {
                output.push('.');
                output.push_str(&significant[1..]);
            }
            let _ = write!(output, "e{exponent:+}");
        }
        output
    }
}
