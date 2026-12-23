//! JSON-based configuration editors emit quoted YAML map keys.
use serde::{Deserialize, Deserializer, de};
use std::collections::BTreeMap;

#[derive(Deserialize)]
#[serde(untagged)]
enum Priority {
    Number(u32),
    Text(String),
}

pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<u32, u32>, D::Error> {
    struct Budgets;
    impl<'de> de::Visitor<'de> for Budgets {
        type Value = BTreeMap<u32, u32>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("priority-to-attempt map with integer or decimal-string keys")
        }

        fn visit_map<M: de::MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
            let mut values = BTreeMap::new();
            while let Some((key, attempts)) = map.next_entry::<Priority, u32>()? {
                let priority = match key {
                    Priority::Number(value) => value,
                    Priority::Text(value) => {
                        if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
                            return Err(de::Error::custom("priority must be an unsigned integer"));
                        }
                        value.parse().map_err(de::Error::custom)?
                    }
                };
                if values.insert(priority, attempts).is_some() {
                    return Err(de::Error::custom("duplicate priority budget"));
                }
            }
            Ok(values)
        }
    }
    deserializer.deserialize_map(Budgets)
}
