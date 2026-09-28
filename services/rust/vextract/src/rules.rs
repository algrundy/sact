//! v1 rules: first-row table headers OR one named regex capture per document.
use crate::{
    config::ExtractionLimits,
    model::{ExtractedField, ExtractedRecord, ExtractionOutput, ParsedDocument},
    ports::RecipeExecutor,
    recipe::{Recipe, Selector, Strategy, ValueType},
    xberg::{READER_ID, input_error},
};
use async_trait::async_trait;
use regex::{Regex, RegexBuilder};
use sact_runtime::ServiceError;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

pub struct RulesExecutor;
fn pattern(value: &str) -> Result<Regex, ServiceError> {
    let regex = RegexBuilder::new(value)
        .size_limit(1_048_576)
        .dfa_size_limit(1_048_576)
        .build()
        .map_err(|_| {
            input_error(
                "invalid_pattern",
                "text pattern must be a bounded Rust regex with a named value group",
            )
        })?;
    if !regex.capture_names().any(|name| name == Some("value")) {
        return Err(input_error(
            "invalid_pattern",
            "text patterns require a named (?P<value>...) capture",
        ));
    }
    Ok(regex)
}
impl RulesExecutor {
    pub fn validate_recipe(recipe: &Recipe) -> Result<(), ServiceError> {
        recipe
            .validate()
            .map_err(|_| input_error("invalid_recipe", "recipe validation failed"))?;
        if recipe.reader != READER_ID {
            return Err(input_error(
                "unsupported_recipe",
                "rules require the xberg-v1 reader",
            ));
        }
        let Strategy::Rules { selectors } = &recipe.strategy else {
            return Err(input_error(
                "unsupported_strategy",
                "this build supports deterministic rules only",
            ));
        };
        let all_columns = selectors
            .values()
            .all(|s| matches!(s, Selector::Column { .. }));
        let all_patterns = selectors
            .values()
            .all(|s| matches!(s, Selector::TextPattern { .. }));
        if !all_columns && !all_patterns {
            return Err(input_error(
                "unsupported_selectors",
                "use either column selectors or text patterns; JSON pointers and mixed selectors are not implemented",
            ));
        }
        for selector in selectors.values() {
            if let Selector::TextPattern { pattern: value } = selector {
                pattern(value)?;
            }
        }
        Ok(())
    }
}
fn field(value: &str, value_type: ValueType, evidence: String) -> Option<ExtractedField> {
    let text = value.trim();
    let value = match value_type {
        ValueType::Boolean => match text {
            "true" => Value::Bool(true),
            "false" => Value::Bool(false),
            _ => return None,
        },
        _ => Value::String(text.to_owned()),
    };
    value_type.accepts(&value).then_some(ExtractedField {
        value,
        evidence: vec![evidence],
    })
}
#[async_trait]
impl RecipeExecutor for RulesExecutor {
    fn version(&self) -> &str {
        "vextract-rules-1"
    }
    fn supports(&self, recipe: &Recipe) -> bool {
        Self::validate_recipe(recipe).is_ok()
    }
    async fn check(&self) -> Result<(), ServiceError> {
        Ok(())
    }
    async fn extract(
        &self,
        document: &ParsedDocument,
        recipe: &Recipe,
        limits: &ExtractionLimits,
    ) -> Result<ExtractionOutput, ServiceError> {
        Self::validate_recipe(recipe)?;
        let Strategy::Rules { selectors } = &recipe.strategy else {
            unreachable!()
        };
        let mut output = ExtractionOutput {
            records: vec![],
            rejected_records: 0,
            diagnostic_codes: vec![],
        };
        let mut diagnostics = BTreeSet::new();
        if document.structure["processing_warnings"]
            .as_array()
            .is_some_and(|v| !v.is_empty())
        {
            diagnostics.insert("parser_warning");
        }
        if selectors
            .values()
            .all(|s| matches!(s, Selector::Column { .. }))
        {
            let tables = document.structure["tables"]
                .as_array()
                .ok_or_else(ServiceError::internal)?;
            let mut matched = false;
            let mut processed = 0;
            for (table_index, table) in tables.iter().enumerate() {
                let cells = table["cells"]
                    .as_array()
                    .ok_or_else(ServiceError::internal)?;
                let Some(header) = cells.first().and_then(Value::as_array) else {
                    continue;
                };
                let names: Vec<_> = header
                    .iter()
                    .map(|v| v.as_str().unwrap_or("").trim())
                    .collect();
                // Required columns must all exist. With all-optional fields,
                // at least one selector must match to select a table.
                let all_required = selectors.iter().all(|(name, selector)| {
                    let Selector::Column { name: column } = selector else {
                        unreachable!()
                    };
                    !recipe.fields[name].required || names.contains(&column.as_str())
                });
                let any_match = selectors.values().any(|s| match s {
                    Selector::Column { name } => names.contains(&name.as_str()),
                    _ => false,
                });
                if !all_required || !any_match {
                    continue;
                }
                matched = true;
                let mut indices = BTreeMap::new();
                for (field_name, selector) in selectors {
                    let Selector::Column { name } = selector else {
                        unreachable!()
                    };
                    let matches: Vec<_> = names
                        .iter()
                        .enumerate()
                        .filter(|(_, n)| **n == name)
                        .map(|(i, _)| i)
                        .collect();
                    if matches.len() > 1 {
                        return Err(input_error(
                            "ambiguous_column",
                            "a selected header occurs more than once",
                        ));
                    }
                    if let Some(index) = matches.first() {
                        indices.insert(field_name, *index);
                    }
                }
                for (row_index, row) in cells.iter().enumerate().skip(1) {
                    processed += 1;
                    if processed > limits.maximum_records {
                        return Err(input_error(
                            "record_limit_exceeded",
                            "table records exceed the configured limit; split the input",
                        ));
                    }
                    let row = row.as_array().ok_or_else(ServiceError::internal)?;
                    let mut fields = BTreeMap::new();
                    let mut valid = row.len() == header.len();
                    for (name, spec) in &recipe.fields {
                        let selected = indices.get(name).and_then(|index| {
                            row.get(*index).and_then(Value::as_str).map(|s| (*index, s))
                        });
                        match selected {
                            Some((_, text)) if text.trim().is_empty() => {
                                if spec.required {
                                    valid = false;
                                }
                            }
                            Some((column_index, text)) => match field(
                                text,
                                spec.value_type,
                                format!("t{table_index}r{row_index}c{column_index}"),
                            ) {
                                Some(value) => {
                                    fields.insert(name.clone(), value);
                                }
                                None => valid = false,
                            },
                            None => {
                                if spec.required {
                                    valid = false;
                                }
                            }
                        }
                    }
                    if valid {
                        output.records.push(ExtractedRecord { fields });
                    } else {
                        output.rejected_records += 1;
                        diagnostics.insert("invalid_table_record");
                    }
                }
            }
            if !matched {
                return Err(input_error(
                    "table_not_found",
                    "no table has the configured required headers",
                ));
            }
        } else {
            let text = document.structure["content"]
                .as_str()
                .ok_or_else(ServiceError::internal)?;
            let mut fields = BTreeMap::new();
            let mut valid = true;
            for (name, selector) in selectors {
                let Selector::TextPattern {
                    pattern: expression,
                } = selector
                else {
                    unreachable!()
                };
                let regex = pattern(expression)?;
                let matches: Vec<_> = regex.captures_iter(text).take(2).collect();
                match matches.as_slice() {
                    [] => {
                        if recipe.fields[name].required {
                            valid = false;
                            diagnostics.insert("required_field_missing");
                        }
                    }
                    [capture] => match capture.name("value").and_then(|m| {
                        field(m.as_str(), recipe.fields[name].value_type, "text".into())
                    }) {
                        Some(value) => {
                            fields.insert(name.clone(), value);
                        }
                        None => {
                            valid = false;
                            diagnostics.insert("invalid_field_value");
                        }
                    },
                    _ => {
                        valid = false;
                        diagnostics.insert("ambiguous_text_match");
                    }
                }
            }
            if valid {
                output.records.push(ExtractedRecord { fields });
            } else {
                output.rejected_records = 1;
            }
        }
        output.diagnostic_codes = diagnostics.into_iter().map(str::to_owned).collect();
        Ok(output)
    }
}
