use std::collections::{BTreeMap, HashMap, HashSet};

use agent_client_protocol::v1::schema::{
    CreateElicitationResponse, ElicitationAcceptAction, ElicitationAction, ElicitationContentValue,
    ElicitationPropertySchema, ElicitationSchema, EnumOption, MultiSelectItems, StringFormat,
    StringPropertySchema,
};
use compact_str::CompactString;
use fleet_core::event::Decision;
use fleet_core::question::{Question, QuestionInput, QuestionOption, Reply, Unanswered};
use fleet_harness::HarnessError;
use regex_automata::meta::Regex;
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::question_number::NumberLimits;

const MAX_PROPERTIES: usize = 64;
const MAX_OPTIONS: usize = 128;
const MAX_STRING_BYTES: usize = 4 * 1024;
const MAX_FORM_TEXT_BYTES: usize = 256 * 1024;
const MAX_REGEX_BYTES: usize = 128 * 1024;
const REGEX_CHARGE: usize = 2 * MAX_REGEX_BYTES;

#[derive(Deserialize)]
struct RawSchema<'a> {
    #[serde(borrow)]
    properties: HashMap<String, &'a RawValue>,
}

/// Reject unverifiable bounds and count regex charges without compiling. The SDK's
/// parsed JSON preserves integer tokens, but not the original decimal spellings.
pub(crate) fn incoming_validator_bytes(schema: &serde_json::Value) -> Result<usize, FormError> {
    let properties = schema["properties"]
        .as_object()
        .ok_or(FormError::InvalidSchema)?;
    let mut charge = 0;
    for property in properties.values() {
        match property["type"].as_str() {
            Some("string") => {
                if let Some(format) = property.get("format")
                    && !matches!(
                        format.as_str(),
                        Some("email" | "uri" | "date" | "date-time")
                    )
                {
                    return Err(FormError::InvalidFormat);
                }
                if property.get("pattern").is_some() {
                    charge += REGEX_CHARGE;
                }
            }
            Some("integer" | "number") => {
                for key in [
                    "minimum",
                    "maximum",
                    "exclusiveMinimum",
                    "exclusiveMaximum",
                    "multipleOf",
                ] {
                    if property.get(key).is_some_and(serde_json::Value::is_f64) {
                        return Err(FormError::InexactNumberLimit);
                    }
                }
            }
            _ => {}
        }
    }
    Ok(charge)
}

fn compile_pattern(pattern: &str) -> Result<Regex, FormError> {
    if pattern.len() > MAX_STRING_BYTES {
        return Err(FormError::InvalidPattern);
    }
    Regex::builder()
        .configure(
            Regex::config()
                .nfa_size_limit(Some(MAX_REGEX_BYTES))
                .hybrid_cache_capacity(MAX_REGEX_BYTES)
                .dfa(false),
        )
        .build(pattern)
        .map_err(|_| FormError::InvalidPattern)
}

pub(crate) enum FormError {
    TooLarge,
    InvalidSchema,
    InvalidPattern,
    InvalidFormat,
    InexactNumberLimit,
    Unsupported,
}

impl FormError {
    pub(crate) const INVALID_PATTERN_DETAIL: &str =
        "requestedSchema contains an invalid, unsupported, or oversized pattern";
    pub(crate) const INVALID_FORMAT_DETAIL: &str =
        "requestedSchema string format must be email, uri, date, or date-time";
    pub(crate) const INEXACT_NUMBER_LIMIT_DETAIL: &str = "requestedSchema numeric bounds must use JSON integers; ACP cannot verify decimal precision";
}

pub(crate) struct FormAnswers {
    fields: HashMap<CompactString, Field>,
    required: HashSet<String>,
    text_limits: HashMap<String, TextLimits>,
}

struct TextLimits {
    min: Option<u32>,
    max: Option<u32>,
    pattern: Option<Regex>,
    format: Option<TextFormat>,
}

impl TextLimits {
    fn from_schema(spec: &StringPropertySchema) -> Result<Option<Self>, FormError> {
        let min = spec.min_length;
        let max = spec.max_length;
        let pattern = spec.pattern.as_deref().map(compile_pattern).transpose()?;
        let format = spec.format.map(TextFormat::from).transpose()?;
        Ok(
            (min.is_some() || max.is_some() || pattern.is_some() || format.is_some()).then_some(
                Self {
                    min,
                    max,
                    pattern,
                    format,
                },
            ),
        )
    }

    fn allows(&self, text: &str) -> bool {
        if self.min.is_some() || self.max.is_some() {
            let len = text.chars().count() as u64;
            if self.min.is_some_and(|min| len < u64::from(min))
                || self.max.is_some_and(|max| len > u64::from(max))
            {
                return false;
            }
        }
        self.format.is_none_or(|format| format.allows(text))
            && self
                .pattern
                .as_ref()
                .is_none_or(|pattern| pattern.is_match(text))
    }
}

#[derive(Clone, Copy)]
enum TextFormat {
    Email,
    Uri,
    Date,
    DateTime,
}

impl TextFormat {
    fn from(format: StringFormat) -> Result<Self, FormError> {
        match format {
            StringFormat::Email => Ok(Self::Email),
            StringFormat::Uri => Ok(Self::Uri),
            StringFormat::Date => Ok(Self::Date),
            StringFormat::DateTime => Ok(Self::DateTime),
            _ => Err(FormError::InvalidFormat),
        }
    }

    fn allows(self, text: &str) -> bool {
        match self {
            Self::Email => text
                .rsplit_once('@')
                .is_some_and(|(local, domain)| mailbox_local_part(local) && mailbox_domain(domain)),
            Self::Uri => iri_string::types::UriStr::new(text).is_ok(),
            Self::Date => {
                text.len() == 10
                    && text.as_bytes()[..4].iter().all(u8::is_ascii_digit)
                    && time::Date::parse(
                        text,
                        time::macros::format_description!("[year]-[month]-[day]"),
                    )
                    .is_ok()
            }
            Self::DateTime => {
                matches!(text.as_bytes().get(10), Some(b'T' | b't'))
                    && time::OffsetDateTime::parse(
                        text,
                        &time::format_description::well_known::Rfc3339,
                    )
                    .is_ok()
            }
        }
    }
}

fn mailbox_local_part(local: &str) -> bool {
    if local.len() > 64 {
        return false;
    }
    if let Some(quoted) = local
        .strip_prefix('"')
        .and_then(|tail| tail.strip_suffix('"'))
    {
        let mut bytes = quoted.bytes();
        while let Some(byte) = bytes.next() {
            match byte {
                b'\\'
                    if bytes
                        .next()
                        .is_some_and(|next| (b' '..=b'~').contains(&next)) => {}
                b' '..=b'!' | b'#'..=b'[' | b']'..=b'~' => {}
                _ => return false,
            }
        }
        return true;
    }
    local.split('.').all(|atom| {
        !atom.is_empty()
            && atom
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"!#$%&'*+-/=?^_`{|}~".contains(&byte))
    })
}

fn mailbox_domain(domain: &str) -> bool {
    if let Some(literal) = domain
        .strip_prefix('[')
        .and_then(|tail| tail.strip_suffix(']'))
    {
        if let Some((tag, address)) = literal.split_once(':') {
            return tag.eq_ignore_ascii_case("ipv6")
                && address.parse::<std::net::Ipv6Addr>().is_ok();
        }
        let mut octets = literal.split('.');
        return (0..4).all(|_| {
            octets.next().is_some_and(|octet| {
                octet.len() <= 3
                    && octet.bytes().all(|byte| byte.is_ascii_digit())
                    && octet.parse::<u8>().is_ok()
            })
        }) && octets.next().is_none();
    }
    domain.len() <= 255
        && domain.split('.').all(|label| {
            let label = label.as_bytes();
            label.len() <= 63
                && label.first().is_some_and(u8::is_ascii_alphanumeric)
                && label.last().is_some_and(u8::is_ascii_alphanumeric)
                && label
                    .iter()
                    .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'-')
        })
}

struct ArrayLimits {
    min: Option<u64>,
    max: Option<u64>,
}

impl ArrayLimits {
    fn allows(&self, count: usize) -> bool {
        let count = u64::try_from(count).unwrap_or(u64::MAX);
        self.min.is_none_or(|min| count >= min) && self.max.is_none_or(|max| count <= max)
    }
}

enum Field {
    Choice {
        values: HashMap<String, ElicitationContentValue>,
        array: Option<ArrayLimits>,
        other: Option<String>,
    },
    Text,
    Integer(Box<NumberLimits>),
    Number(Box<NumberLimits>),
}

impl FormAnswers {
    pub(crate) fn from_schema(
        raw: &RawValue,
        message: &str,
    ) -> Result<(Vec<Question>, Self), FormError> {
        let schema: ElicitationSchema = decode_schema(raw)?;
        check_size(&schema, message)?;
        let raw_fields: RawSchema<'_> = decode_schema(raw)?;
        let number_limits = |id: &str| {
            let raw = raw_fields
                .properties
                .get(id)
                .ok_or(FormError::InvalidSchema)?;
            decode_schema(raw).map(Box::new)
        };
        let required_keys: HashSet<String> = schema.required.iter().flatten().cloned().collect();
        let mut questions = Vec::new();
        let mut fields = HashMap::new();
        let mut text_limits = HashMap::new();
        for (id, property) in &schema.properties {
            if let ElicitationPropertySchema::String(spec) = property
                && let Some(limits) = TextLimits::from_schema(spec)?
            {
                text_limits.insert(id.clone(), limits);
            }
            let required = required_keys.contains(id);
            if !required
                && let Some(base) = id.strip_suffix("_other")
                && is_other_field(id, base, &schema)
            {
                continue;
            }
            let other_id = format!("{id}_other");
            let other = (!required
                && !required_keys.contains(&other_id)
                && is_other_field(&other_id, id, &schema))
            .then_some(other_id);
            let (title, input, field) = match property {
                ElicitationPropertySchema::String(spec) => {
                    let (input, field) = if let Some(options) = &spec.one_of {
                        choices(titled(options), None, other)?
                    } else if let Some(values) = &spec.enum_values {
                        choices(untitled(values), None, other)?
                    } else {
                        (QuestionInput::Text { multiline: false }, Field::Text)
                    };
                    (&spec.title, input, field)
                }
                ElicitationPropertySchema::Array(spec) => {
                    let array = Some(ArrayLimits {
                        min: spec.min_items,
                        max: spec.max_items,
                    });
                    let (input, field) = match &spec.items {
                        MultiSelectItems::String(items) => {
                            choices(untitled(&items.values), array, other)
                        }
                        MultiSelectItems::Titled(items) => {
                            choices(titled(&items.options), array, other)
                        }
                        _ => Err(FormError::Unsupported),
                    }?;
                    (&spec.title, input, field)
                }
                ElicitationPropertySchema::Integer(spec) => (
                    &spec.title,
                    QuestionInput::Number,
                    Field::Integer(number_limits(id)?),
                ),
                ElicitationPropertySchema::Number(spec) => (
                    &spec.title,
                    QuestionInput::Number,
                    Field::Number(number_limits(id)?),
                ),
                ElicitationPropertySchema::Boolean(spec) => {
                    let (input, field) = choices(
                        [
                            ("Yes", ElicitationContentValue::Boolean(true)),
                            ("No", ElicitationContentValue::Boolean(false)),
                        ],
                        None,
                        None,
                    )?;
                    (&spec.title, input, field)
                }
                _ => return Err(FormError::Unsupported),
            };
            let key = CompactString::from(id.as_str());
            fields.insert(key.clone(), field);
            let title = title.as_ref().unwrap_or(id);
            let prompt = if questions.is_empty() && !message.trim().is_empty() && message != title {
                format!("{message}\n\n{title}")
            } else {
                title.clone()
            };
            questions.push(Question {
                id: key,
                header: CompactString::default(),
                prompt,
                input,
                required,
                secret: true,
                placeholder: None,
            });
        }
        if questions.is_empty() {
            return Err(FormError::Unsupported);
        }
        Ok((
            questions,
            Self {
                fields,
                required: required_keys,
                text_limits,
            },
        ))
    }

    pub(crate) fn response(
        &self,
        decision: &Decision,
    ) -> Result<CreateElicitationResponse, HarnessError> {
        let answers = match decision {
            Decision::Answers { answers } => answers,
            Decision::Cancelled => {
                return Ok(CreateElicitationResponse::new(ElicitationAction::Cancel));
            }
            _ => {
                return Err(HarnessError::Unsupported(
                    "only structured answers to ACP forms",
                ));
            }
        };
        if answers.iter().any(|answer| {
            matches!(
                answer.reply,
                Reply::Unanswered {
                    reason: Unanswered::Dismissed | Unanswered::RepliedInChat
                }
            )
        }) {
            return Ok(CreateElicitationResponse::new(ElicitationAction::Cancel));
        }
        let mut content = BTreeMap::new();
        for answer in answers {
            let Reply::Given { chosen, text, .. } = &answer.reply else {
                continue;
            };
            let id = &answer.question;
            let invalid =
                || HarnessError::Protocol(format!("answer for `{id}` does not fit the ACP form"));
            let field = self.fields.get(id).ok_or_else(invalid)?;
            let text = text.as_ref().filter(|text| !text.trim().is_empty());
            let value = match field {
                Field::Choice {
                    values,
                    array,
                    other,
                } => {
                    if let Some(text) = text {
                        let key = other.as_ref().ok_or_else(invalid)?;
                        content.insert(key.clone(), ElicitationContentValue::String(text.clone()));
                    }
                    match chosen.as_slice() {
                        [] => continue,
                        picks if array.is_some() => {
                            if array
                                .as_ref()
                                .is_some_and(|limits| !limits.allows(picks.len()))
                            {
                                return Ok(CreateElicitationResponse::new(
                                    ElicitationAction::Decline,
                                ));
                            }
                            let picks = picks
                                .iter()
                                .map(|label| match values.get(label) {
                                    Some(ElicitationContentValue::String(value)) => {
                                        Ok(value.clone())
                                    }
                                    _ => Err(invalid()),
                                })
                                .collect::<Result<Vec<_>, _>>()?;
                            ElicitationContentValue::StringArray(picks)
                        }
                        [label] if text.is_none() => values.get(label).ok_or_else(invalid)?.clone(),
                        _ => return Err(invalid()),
                    }
                }
                Field::Text => {
                    let Some(text) = text else { continue };
                    ElicitationContentValue::String(text.clone())
                }
                Field::Integer(limits) => {
                    let value = text
                        .and_then(|value| value.parse::<i64>().ok())
                        .ok_or_else(invalid)?;
                    if !limits.allows(&value.to_string()) {
                        return Ok(CreateElicitationResponse::new(ElicitationAction::Decline));
                    }
                    ElicitationContentValue::Integer(value)
                }
                Field::Number(limits) => {
                    let text = text.ok_or_else(invalid)?;
                    let value = text
                        .parse::<f64>()
                        .ok()
                        .filter(|value| value.is_finite())
                        .ok_or_else(invalid)?;
                    if !serde_json::to_string(&value)
                        .is_ok_and(|wire| limits.allows_round_trip(text, &wire))
                    {
                        return Ok(CreateElicitationResponse::new(ElicitationAction::Decline));
                    }
                    ElicitationContentValue::Number(value)
                }
            };
            content.insert(id.to_string(), value);
        }
        let action =
            if content.is_empty() || !self.required.iter().all(|key| content.contains_key(key))
                || content.iter().any(|(key, value)| {
                    matches!(value, ElicitationContentValue::String(text) if self.text_limits.get(key).is_some_and(|limits| !limits.allows(text)))
                })
            {
                ElicitationAction::Decline
            } else {
                ElicitationAction::Accept(ElicitationAcceptAction::new().content(content))
            };
        Ok(CreateElicitationResponse::new(action))
    }
}

fn decode_schema<'a, T: Deserialize<'a>>(raw: &'a RawValue) -> Result<T, FormError> {
    serde_json::from_str(raw.get()).map_err(|_| FormError::InvalidSchema)
}

fn is_other_field(id: &str, base: &str, schema: &ElicitationSchema) -> bool {
    base.strip_prefix('q').is_some_and(|digits| {
        !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
    }) && matches!(schema.properties.get(id), Some(ElicitationPropertySchema::String(spec)) if spec.one_of.is_none() && spec.enum_values.is_none())
        && match schema.properties.get(base) {
            Some(ElicitationPropertySchema::String(spec)) => {
                spec.one_of.is_some() || spec.enum_values.is_some()
            }
            Some(ElicitationPropertySchema::Array(_)) => true,
            _ => false,
        }
}

fn titled(options: &[EnumOption]) -> impl Iterator<Item = (&str, ElicitationContentValue)> {
    options
        .iter()
        .map(|option| (option.title.as_str(), option.value.clone().into()))
}

fn untitled(values: &[String]) -> impl Iterator<Item = (&str, ElicitationContentValue)> {
    values
        .iter()
        .map(|value| (value.as_str(), value.clone().into()))
}

fn choices<'a>(
    raw: impl IntoIterator<Item = (&'a str, ElicitationContentValue)>,
    array: Option<ArrayLimits>,
    other: Option<String>,
) -> Result<(QuestionInput, Field), FormError> {
    let raw: Vec<_> = raw.into_iter().collect();
    if raw.is_empty() {
        return Err(FormError::Unsupported);
    }
    let mut originals: HashMap<_, _> = raw.iter().map(|(title, _)| (*title, 1_usize)).collect();
    let mut options = Vec::new();
    let mut values = HashMap::new();
    for (title, value) in raw {
        let mut suffix = originals.get(title).copied().unwrap_or(1);
        let label = if suffix == 1 {
            title.to_owned()
        } else {
            loop {
                let label = format!("{title} ({suffix})");
                if !originals.contains_key(label.as_str()) {
                    break label;
                }
                suffix += 1;
            }
        };
        originals.insert(title, suffix + 1);
        options.push(QuestionOption::new(label.clone()));
        values.insert(label, value);
    }
    Ok((
        QuestionInput::Choice {
            options,
            multi_select: array.is_some(),
            other: other.is_some(),
        },
        Field::Choice {
            values,
            array,
            other,
        },
    ))
}

fn check_size(schema: &ElicitationSchema, message: &str) -> Result<(), FormError> {
    let required = schema.required.as_deref().unwrap_or_default();
    if schema.properties.len() > MAX_PROPERTIES || required.len() > MAX_PROPERTIES {
        return Err(FormError::TooLarge);
    }
    let mut budget = TextBudget(MAX_FORM_TEXT_BYTES);
    budget.charge(message)?;
    for key in required {
        budget.charge(key)?;
    }
    for (id, property) in &schema.properties {
        budget.charge(id)?;
        let title = match property {
            ElicitationPropertySchema::String(spec) => {
                if let Some(options) = &spec.one_of {
                    budget.titled(options)?;
                } else if let Some(values) = &spec.enum_values {
                    budget.untitled(values)?;
                }
                &spec.title
            }
            ElicitationPropertySchema::Array(spec) => {
                match &spec.items {
                    MultiSelectItems::String(items) => budget.untitled(&items.values)?,
                    MultiSelectItems::Titled(items) => budget.titled(&items.options)?,
                    _ => return Err(FormError::Unsupported),
                }
                &spec.title
            }
            ElicitationPropertySchema::Integer(spec) => &spec.title,
            ElicitationPropertySchema::Number(spec) => &spec.title,
            ElicitationPropertySchema::Boolean(spec) => &spec.title,
            _ => return Err(FormError::Unsupported),
        };
        if let Some(title) = title {
            budget.charge(title)?;
        }
    }
    Ok(())
}

struct TextBudget(usize);

impl TextBudget {
    fn charge(&mut self, text: &str) -> Result<(), FormError> {
        if text.len() > MAX_STRING_BYTES {
            return Err(FormError::TooLarge);
        }
        self.0 = self.0.checked_sub(text.len()).ok_or(FormError::TooLarge)?;
        Ok(())
    }

    fn titled(&mut self, options: &[EnumOption]) -> Result<(), FormError> {
        if options.len() > MAX_OPTIONS {
            return Err(FormError::TooLarge);
        }
        for option in options {
            self.charge(&option.title)?;
            self.charge(&option.value)?;
        }
        Ok(())
    }

    fn untitled(&mut self, values: &[String]) -> Result<(), FormError> {
        if values.len() > MAX_OPTIONS {
            return Err(FormError::TooLarge);
        }
        values.iter().try_for_each(|value| self.charge(value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_core::question::Answer;
    use serde_json::{json, value::to_raw_value};

    #[test]
    fn light_gate_compiled_validator_has_a_bounded_dfa_cache() {
        let pattern = compile_pattern("[a-z]+$").ok().unwrap();
        assert!(pattern.get_config().get_hybrid_cache_capacity() <= 128 * 1024);
    }

    #[test]
    fn review_5_declines_a_number_that_rounds_into_range() {
        let schema = to_raw_value(&json!({"type":"object","properties":{
            "value":{"type":"number","maximum":9_007_199_254_740_992_i64}
        }}))
        .unwrap();
        let (_, form) = FormAnswers::from_schema(&schema, "").ok().unwrap();
        let response = |text: &str| {
            serde_json::to_value(
                form.response(&Decision::Answers {
                    answers: vec![Answer {
                        question: "value".into(),
                        reply: Reply::Given {
                            chosen: vec![],
                            text: Some(text.to_owned()),
                            notes: None,
                        },
                    }],
                })
                .unwrap(),
            )
            .unwrap()
        };
        assert_eq!(response("9007199254740993"), json!({"action":"decline"}));
        assert_eq!(
            response("9007199254740992"),
            json!({"action":"accept","content":{"value":9_007_199_254_740_992_f64}})
        );
    }

    #[test]
    fn review_5_refuses_a_pattern_over_the_compile_limit() {
        let pattern = "a{20000}";
        assert!(Regex::new(pattern).is_ok());
        let schema = to_raw_value(&json!({"type":"object","properties":{
            "text":{"type":"string","pattern":pattern}
        }}))
        .unwrap();
        assert!(matches!(
            FormAnswers::from_schema(&schema, ""),
            Err(FormError::InvalidPattern)
        ));
    }
}
