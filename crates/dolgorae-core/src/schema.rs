//! Pure-Rust JSON Schema subset validator for drivers with `native_output_schema == false`.
//!
//! Enforces `type` (accepting finite integer-valued floats for `"integer"`),
//! `required`, `properties`, `additionalProperties`, `minProperties`,
//! `maxProperties`, `items`, `minItems`, `maxItems`, `uniqueItems`, `enum`,
//! `const`, `minLength`, `maxLength`, `minimum`, `maximum`,
//! `exclusiveMinimum`, `exclusiveMaximum`, `multipleOf`, `allOf`, `anyOf`,
//! `oneOf`, and `not`. Schema keywords outside this pure-Rust subset (such as
//! `$ref` and `pattern`) are only enforced natively by drivers that support
//! them. Mismatches record `{ validated: false, errors }` and fail the
//! completed turn with `OUTPUT_SCHEMA_MISMATCH`.

use serde_json::Value;

use crate::types::SchemaValidationResult;

const MAX_SCHEMA_DEPTH: usize = 32;
const MAX_SCHEMA_ERRORS: usize = 16;

/// Validates `instance` against a JSON Schema subset `schema`.
pub fn validate_json_schema(schema: &Value, instance: &Value) -> SchemaValidationResult {
    let mut errors = Vec::new();
    validate_node(schema, instance, "$", 0, &mut errors);
    SchemaValidationResult {
        validated: errors.is_empty(),
        errors,
    }
}

fn push_error(errors: &mut Vec<String>, msg: String) {
    if errors.len() < MAX_SCHEMA_ERRORS {
        errors.push(msg);
    }
}

fn validate_node(
    schema: &Value,
    instance: &Value,
    path: &str,
    depth: usize,
    errors: &mut Vec<String>,
) {
    if errors.len() >= MAX_SCHEMA_ERRORS {
        return;
    }
    if depth >= MAX_SCHEMA_DEPTH {
        push_error(
            errors,
            format!("{path}: schema validation exceeded maximum nesting depth"),
        );
        return;
    }
    match schema {
        Value::Bool(true) => return,
        Value::Bool(false) => {
            push_error(errors, format!("{path}: schema forbids any value"));
            return;
        }
        Value::Object(_) => {}
        _ => return,
    }
    let Some(obj) = schema.as_object() else {
        return;
    };

    if obj.contains_key("const") {
        let expected_const = &obj["const"];
        if !json_values_equal(instance, expected_const) {
            push_error(errors, format!("{path}: value does not match const"));
        }
    }

    if let Some(enum_vals) = obj.get("enum").and_then(Value::as_array)
        && !enum_vals.iter().any(|v| json_values_equal(v, instance))
    {
        push_error(errors, format!("{path}: value is not in allowed enum set"));
    }

    if let Some(type_val) = obj.get("type")
        && !matches_type_spec(type_val, instance)
    {
        push_error(
            errors,
            format!(
                "{path}: expected type {type_val}, got {}",
                json_type_name(instance)
            ),
        );
        return;
    }

    validate_string_bounds(obj, instance, path, errors);
    validate_number_bounds(obj, instance, path, errors);
    validate_object_constraints(obj, instance, path, depth, errors);
    validate_array_constraints(obj, instance, path, depth, errors);
    validate_combinators(obj, instance, path, depth, errors);
}

fn validate_string_bounds(
    obj: &serde_json::Map<String, Value>,
    instance: &Value,
    path: &str,
    errors: &mut Vec<String>,
) {
    let Some(s) = instance.as_str() else {
        return;
    };
    let char_len = s.chars().count();
    if let Some(min_len) = obj.get("minLength").and_then(Value::as_u64)
        && (char_len as u64) < min_len
    {
        push_error(
            errors,
            format!("{path}: string length {char_len} is less than minLength {min_len}"),
        );
    }
    if let Some(max_len) = obj.get("maxLength").and_then(Value::as_u64)
        && (char_len as u64) > max_len
    {
        push_error(
            errors,
            format!("{path}: string length {char_len} exceeds maxLength {max_len}"),
        );
    }
}

fn validate_number_bounds(
    obj: &serde_json::Map<String, Value>,
    instance: &Value,
    path: &str,
    errors: &mut Vec<String>,
) {
    let Some(num) = instance.as_number() else {
        return;
    };
    let Some(n) = num.as_f64() else {
        return;
    };
    if !n.is_finite() {
        return;
    }
    if let Some(min) = obj.get("minimum").and_then(Value::as_f64)
        && n < min
    {
        push_error(
            errors,
            format!("{path}: value {num} is less than minimum {min}"),
        );
    }
    if let Some(max) = obj.get("maximum").and_then(Value::as_f64)
        && n > max
    {
        push_error(errors, format!("{path}: value {num} exceeds maximum {max}"));
    }
    if let Some(ex_min) = obj.get("exclusiveMinimum").and_then(Value::as_f64)
        && n <= ex_min
    {
        push_error(
            errors,
            format!("{path}: value {num} must be > exclusiveMinimum {ex_min}"),
        );
    }
    if let Some(ex_max) = obj.get("exclusiveMaximum").and_then(Value::as_f64)
        && n >= ex_max
    {
        push_error(
            errors,
            format!("{path}: value {num} must be < exclusiveMaximum {ex_max}"),
        );
    }
    if let Some(div) = obj.get("multipleOf").and_then(Value::as_f64)
        && div > 0.0
        && div.is_finite()
    {
        let ratio = n / div;
        if !ratio.is_finite() || (ratio - ratio.round()).abs() > 1e-9 {
            push_error(
                errors,
                format!("{path}: value {num} is not a multiple of {div}"),
            );
        }
    }
}

fn validate_object_constraints(
    obj: &serde_json::Map<String, Value>,
    instance: &Value,
    path: &str,
    depth: usize,
    errors: &mut Vec<String>,
) {
    let Some(inst_obj) = instance.as_object() else {
        return;
    };
    if let Some(min_props) = obj.get("minProperties").and_then(Value::as_u64)
        && (inst_obj.len() as u64) < min_props
    {
        push_error(
            errors,
            format!(
                "{path}: object property count {} is less than minProperties {min_props}",
                inst_obj.len()
            ),
        );
    }
    if let Some(max_props) = obj.get("maxProperties").and_then(Value::as_u64)
        && (inst_obj.len() as u64) > max_props
    {
        push_error(
            errors,
            format!(
                "{path}: object property count {} exceeds maxProperties {max_props}",
                inst_obj.len()
            ),
        );
    }
    if let Some(req) = obj.get("required").and_then(Value::as_array) {
        for field in req.iter().filter_map(Value::as_str) {
            if !inst_obj.contains_key(field) {
                push_error(
                    errors,
                    format!("{path}: missing required property '{field}'"),
                );
            }
        }
    }

    let props = obj.get("properties").and_then(Value::as_object);
    if let Some(props_map) = props {
        for (k, sub_schema) in props_map {
            if let Some(val) = inst_obj.get(k) {
                validate_node(sub_schema, val, &format!("{path}.{k}"), depth + 1, errors);
            }
        }
    }

    if let Some(additional) = obj.get("additionalProperties") {
        let mut saw_disallowed_extra = false;
        let mut extra_idx = 0usize;
        for (k, val) in inst_obj {
            if props.is_some_and(|p| p.contains_key(k)) {
                continue;
            }
            match additional {
                Value::Bool(true) => {}
                Value::Bool(false) => {
                    saw_disallowed_extra = true;
                }
                sub_schema @ Value::Object(_) => {
                    validate_node(
                        sub_schema,
                        val,
                        &format!("{path}.<extra:{extra_idx}>"),
                        depth + 1,
                        errors,
                    );
                    extra_idx += 1;
                }
                _ => {}
            }
        }
        if saw_disallowed_extra {
            push_error(errors, format!("{path}: additional property not allowed"));
        }
    }
}

fn validate_array_constraints(
    obj: &serde_json::Map<String, Value>,
    instance: &Value,
    path: &str,
    depth: usize,
    errors: &mut Vec<String>,
) {
    let Some(inst_arr) = instance.as_array() else {
        return;
    };
    if let Some(min_items) = obj.get("minItems").and_then(Value::as_u64)
        && (inst_arr.len() as u64) < min_items
    {
        push_error(
            errors,
            format!(
                "{path}: array length {} is less than minItems {min_items}",
                inst_arr.len()
            ),
        );
    }
    if let Some(max_items) = obj.get("maxItems").and_then(Value::as_u64)
        && (inst_arr.len() as u64) > max_items
    {
        push_error(
            errors,
            format!(
                "{path}: array length {} exceeds maxItems {max_items}",
                inst_arr.len()
            ),
        );
    }
    if obj.get("uniqueItems").and_then(Value::as_bool) == Some(true) {
        'outer: for i in 0..inst_arr.len() {
            for j in (i + 1)..inst_arr.len() {
                if json_values_equal(&inst_arr[i], &inst_arr[j]) {
                    push_error(errors, format!("{path}: array items must be unique"));
                    break 'outer;
                }
            }
        }
    }
    if let Some(items_schema) = obj.get("items") {
        for (idx, elem) in inst_arr.iter().enumerate() {
            if errors.len() >= MAX_SCHEMA_ERRORS {
                break;
            }
            validate_node(
                items_schema,
                elem,
                &format!("{path}[{idx}]"),
                depth + 1,
                errors,
            );
        }
    }
}

fn validate_combinators(
    obj: &serde_json::Map<String, Value>,
    instance: &Value,
    path: &str,
    depth: usize,
    errors: &mut Vec<String>,
) {
    if let Some(all_of) = obj.get("allOf").and_then(Value::as_array) {
        for sub in all_of {
            validate_node(sub, instance, path, depth + 1, errors);
        }
    }
    if let Some(any_of) = obj.get("anyOf").and_then(Value::as_array) {
        let matched = any_of.iter().any(|sub| {
            let mut sub_errors = Vec::new();
            validate_node(sub, instance, path, depth + 1, &mut sub_errors);
            sub_errors.is_empty()
        });
        if !matched {
            push_error(errors, format!("{path}: value does not satisfy anyOf"));
        }
    }
    if let Some(one_of) = obj.get("oneOf").and_then(Value::as_array) {
        let match_count = one_of
            .iter()
            .filter(|sub| {
                let mut sub_errors = Vec::new();
                validate_node(sub, instance, path, depth + 1, &mut sub_errors);
                sub_errors.is_empty()
            })
            .count();
        if match_count != 1 {
            push_error(
                errors,
                format!(
                    "{path}: value must match exactly one schema in oneOf (matched {match_count})"
                ),
            );
        }
    }
    if let Some(not_schema) = obj.get("not") {
        let mut sub_errors = Vec::new();
        validate_node(not_schema, instance, path, depth + 1, &mut sub_errors);
        if sub_errors.is_empty() {
            push_error(
                errors,
                format!("{path}: value must not satisfy `not` schema"),
            );
        }
    }
}

fn matches_type_spec(type_spec: &Value, instance: &Value) -> bool {
    match type_spec {
        Value::String(t) => matches_single_type(t, instance),
        Value::Array(list) => list
            .iter()
            .filter_map(Value::as_str)
            .any(|t| matches_single_type(t, instance)),
        _ => true,
    }
}

fn matches_single_type(expected: &str, instance: &Value) -> bool {
    match expected {
        "null" => instance.is_null(),
        "boolean" => instance.is_boolean(),
        "integer" => {
            instance.as_i64().is_some()
                || instance.as_u64().is_some()
                || instance
                    .as_f64()
                    .is_some_and(|f| f.is_finite() && f.fract() == 0.0)
        }
        "number" => instance.is_number(),
        "string" => instance.is_string(),
        "array" => instance.is_array(),
        "object" => instance.is_object(),
        _ => true,
    }
}

fn number_as_i128(n: &serde_json::Number) -> Option<i128> {
    if let Some(i) = n.as_i64() {
        return Some(i128::from(i));
    }
    if let Some(u) = n.as_u64() {
        return Some(i128::from(u));
    }
    let f = n.as_f64()?;
    if f.is_finite() && f.fract() == 0.0 && f >= (i64::MIN as f64) && f < 18446744073709551616.0 {
        return Some(f as i128);
    }
    None
}

fn json_values_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(na), Value::Number(nb)) => match (number_as_i128(na), number_as_i128(nb)) {
            (Some(ia), Some(ib)) => ia == ib,
            (Some(_), None) | (None, Some(_)) => false,
            (None, None) => na
                .as_f64()
                .zip(nb.as_f64())
                .is_some_and(|(fa, fb)| fa.is_finite() && fb.is_finite() && fa == fb),
        },
        (Value::Array(la), Value::Array(lb)) => {
            la.len() == lb.len()
                && la
                    .iter()
                    .zip(lb.iter())
                    .all(|(xa, xb)| json_values_equal(xa, xb))
        }
        (Value::Object(oa), Value::Object(ob)) => {
            oa.len() == ob.len()
                && oa
                    .iter()
                    .all(|(k, va)| ob.get(k).is_some_and(|vb| json_values_equal(va, vb)))
        }
        _ => a == b,
    }
}

fn json_type_name(val: &Value) -> &'static str {
    match val {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn json_schema_rejects_and_redacts_across_all_supported_keywords() {
        // integer float equivalence and failure on fractional
        assert!(validate_json_schema(&json!({"type": "integer"}), &json!(5.0)).validated);
        assert!(!validate_json_schema(&json!({"type": "integer"}), &json!(5.5)).validated);

        // F3: const / enum / uniqueItems mathematical equality (5 == 5.0)
        assert!(validate_json_schema(&json!({"const": 5}), &json!(5.0)).validated);
        assert!(validate_json_schema(&json!({"enum": [5, "x"]}), &json!(5.0)).validated);
        assert!(!validate_json_schema(&json!({"uniqueItems": true}), &json!([1, 1.0])).validated);

        // String minLength / maxLength report observed length without echoing raw contents.
        let canary = "CANARY_SECRET_XYZ_987";
        let s_min =
            validate_json_schema(&json!({"type": "string", "minLength": 25}), &json!(canary));
        assert!(!s_min.validated);
        assert!(s_min.errors[0].contains("21") && s_min.errors[0].contains("25"));
        assert!(!s_min.errors[0].contains(canary));
        let s_max =
            validate_json_schema(&json!({"type": "string", "maxLength": 5}), &json!(canary));
        assert!(!s_max.validated);
        assert!(s_max.errors[0].contains("21") && s_max.errors[0].contains("5"));
        assert!(!s_max.errors[0].contains(canary));
        let const_str = validate_json_schema(&json!({"const": "expected"}), &json!(canary));
        assert!(!const_str.validated && !const_str.errors[0].contains(canary));
        let enum_str = validate_json_schema(&json!({"enum": ["a", "b"]}), &json!(canary));
        assert!(!enum_str.validated && !enum_str.errors[0].contains(canary));

        // Number bounds & F2 unscaled multipleOf report exact observed numbers.
        let n_min = validate_json_schema(&json!({"minimum": 10}), &json!(7));
        assert!(!n_min.validated);
        assert!(n_min.errors[0].contains("value 7 is less than minimum 10"));
        let n_max = validate_json_schema(&json!({"maximum": 10}), &json!(17));
        assert!(!n_max.validated);
        assert!(n_max.errors[0].contains("value 17 exceeds maximum 10"));
        let ex_min = validate_json_schema(&json!({"exclusiveMinimum": 5}), &json!(5));
        assert!(!ex_min.validated);
        assert!(ex_min.errors[0].contains("value 5 must be > exclusiveMinimum 5"));
        let ex_max = validate_json_schema(&json!({"exclusiveMaximum": 5}), &json!(5));
        assert!(!ex_max.validated);
        assert!(ex_max.errors[0].contains("value 5 must be < exclusiveMaximum 5"));
        assert!(validate_json_schema(&json!({"multipleOf": 0.1}), &json!(0.3)).validated);
        assert!(!validate_json_schema(&json!({"multipleOf": 1}), &json!(1000000000.5)).validated);
        let mul_bad = validate_json_schema(&json!({"multipleOf": 3}), &json!(10));
        assert!(!mul_bad.validated);
        assert!(mul_bad.errors[0].contains("value 10 is not a multiple of 3"));

        // Integers beyond 2^53 preserve exact precision in error messages.
        let big_max = validate_json_schema(&json!({"maximum": 100}), &json!(9007199254740993_i64));
        assert!(!big_max.validated);
        assert!(big_max.errors[0].contains("9007199254740993"));
        assert!(!big_max.errors[0].contains("9007199254740992"));
        let big_min = validate_json_schema(
            &json!({"minimum": 10000000000000000_i64}),
            &json!(9007199254740993_i64),
        );
        assert!(!big_min.validated);
        assert!(big_min.errors[0].contains("9007199254740993"));

        // Array & object length/property bounds report observed counts.
        let arr_min = validate_json_schema(&json!({"minItems": 2}), &json!([1]));
        assert!(!arr_min.validated);
        assert!(arr_min.errors[0].contains("array length 1 is less than minItems 2"));
        let arr_max = validate_json_schema(&json!({"maxItems": 1}), &json!([1, 2]));
        assert!(!arr_max.validated);
        assert!(arr_max.errors[0].contains("array length 2 exceeds maxItems 1"));
        let obj_min = validate_json_schema(&json!({"minProperties": 2}), &json!({"a": 1}));
        assert!(!obj_min.validated);
        assert!(obj_min.errors[0].contains("object property count 1 is less than minProperties 2"));
        let obj_max = validate_json_schema(&json!({"maxProperties": 1}), &json!({"a": 1, "b": 2}));
        assert!(!obj_max.validated);
        assert!(obj_max.errors[0].contains("object property count 2 exceeds maxProperties 1"));

        // Combinators: allOf / anyOf / oneOf (0 matches & 2 matches) / not
        assert!(
            !validate_json_schema(
                &json!({"allOf": [{"type": "string"}, {"minLength": 5}]}),
                &json!("abc")
            )
            .validated
        );
        assert!(
            !validate_json_schema(
                &json!({"anyOf": [{"type": "integer"}, {"const": "ok"}]}),
                &json!("nope")
            )
            .validated
        );
        let one_of_two = validate_json_schema(
            &json!({"oneOf": [{"type": "integer"}, {"minimum": 1}]}),
            &json!(5),
        );
        assert!(!one_of_two.validated);
        assert!(one_of_two.errors[0].contains("(matched 2)"));
        let one_of_err = validate_json_schema(
            &json!({"oneOf": [{"const": "a"}, {"const": "b"}]}),
            &json!("c"),
        );
        assert!(!one_of_err.validated);
        assert!(one_of_err.errors[0].contains("(matched 0)"));

        // L6: >2^53 integers must not collide under f64 coercion
        assert!(!json_values_equal(
            &json!(9007199254740992_i64),
            &json!(9007199254740993_i64)
        ));
        assert!(
            !validate_json_schema(
                &json!({"const": 9007199254740992_i64}),
                &json!(9007199254740993_i64)
            )
            .validated
        );
        assert!(json_values_equal(&json!(u64::MAX), &json!(u64::MAX)));
        assert!(json_values_equal(
            &json!(i64::MIN),
            &json!(-9223372036854775808.0)
        ));
        assert!(!json_values_equal(
            &json!(u64::MAX),
            &json!(18446744073709551616.0)
        ));
        assert!(!validate_json_schema(&json!({"not": {"const": "bad"}}), &json!("bad")).validated);

        // Nesting depth cap (32)
        let mut deep_schema = json!({"type": "integer"});
        let mut deep_val = json!(1);
        for _ in 0..34 {
            deep_schema = json!({"type": "object", "properties": {"next": deep_schema}});
            deep_val = json!({"next": deep_val});
        }
        let depth_res = validate_json_schema(&deep_schema, &deep_val);
        assert!(!depth_res.validated);
        assert!(depth_res.errors[0].contains("depth"));
    }

    #[test]
    #[ignore = "deploy-tier"]
    fn deploy_deep_schema_and_high_cardinality_validation_stress() {
        const NUM_PROPS: usize = 500;
        const NUM_ITEMS: usize = 1_000;

        let mut properties = serde_json::Map::with_capacity(NUM_PROPS);
        let mut required = Vec::with_capacity(NUM_PROPS);
        let mut instance = serde_json::Map::with_capacity(NUM_PROPS);
        for i in 0..NUM_PROPS {
            let key = format!("field_{i}");
            properties.insert(key.clone(), json!({"type": "integer", "minimum": 0}));
            required.push(json!(key));
            instance.insert(key, json!(i));
        }
        let wide_schema = json!({
            "type": "object",
            "properties": properties,
            "required": required,
            "additionalProperties": false
        });
        assert!(validate_json_schema(&wide_schema, &Value::Object(instance.clone())).validated);
        instance.insert("unexpected".to_owned(), json!(1));
        assert!(!validate_json_schema(&wide_schema, &Value::Object(instance)).validated);

        let unique_schema = json!({
            "type": "array",
            "minItems": NUM_ITEMS,
            "maxItems": NUM_ITEMS,
            "uniqueItems": true,
            "items": {"type": "integer"}
        });
        let mut items: Vec<Value> = (0..NUM_ITEMS).map(|i| json!(i)).collect();
        assert!(validate_json_schema(&unique_schema, &Value::Array(items.clone())).validated);
        items[NUM_ITEMS - 1] = json!(0);
        assert!(!validate_json_schema(&unique_schema, &Value::Array(items)).validated);

        let mut ok_schema = json!({"type": "integer"});
        let mut ok_val = json!(42);
        for _ in 0..31 {
            ok_schema = json!({"type": "object", "properties": {"n": ok_schema}});
            ok_val = json!({"n": ok_val});
        }
        assert!(validate_json_schema(&ok_schema, &ok_val).validated);

        let deep_schema = json!({"type": "object", "properties": {"n": {"type": "object", "properties": {"n": ok_schema}}}});
        let deep_val = json!({"n": {"n": ok_val}});
        let deep_res = validate_json_schema(&deep_schema, &deep_val);
        assert!(!deep_res.validated);
        assert!(deep_res.errors[0].contains("depth"));
    }
}
