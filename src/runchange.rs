use qxsql::{DbValue, Record};
use serde::{Deserialize, Deserializer, Serialize};

use crate::rpctype::RpcTypeStr;

/// Change of a run and its competitor, param of `updateRun`.
///
/// Only the fields present are changed, a nullable one is cleared by null.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, RpcTypeStr)]
#[serde(deny_unknown_fields)]
pub struct RunChange {
    pub run_id: i64,
    #[serde(default)]
    pub run: RunFieldsChange,
    /// Change of the run's competitor, it shows in all the stages.
    #[serde(default)]
    pub competitor: CompetitorFieldsChange,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
}

/// Distinguishes null, `Some(None)`, from a missing field, which is left to `#[serde(default)]`.
fn present<'de, T: Deserialize<'de>, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Option<T>>, D::Error> {
    Option::<T>::deserialize(deserializer).map(Some)
}

/// Struct of optional fields named by the DB columns, `nullable` ones can be set to NULL.
macro_rules! fields_change {
    ($(#[$meta:meta])* $name:ident { nullable { $($nullable:ident: $nullable_ty:ty,)* } not_null { $($not_null:ident: $not_null_ty:ty,)* } }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, RpcTypeStr)]
        #[serde(deny_unknown_fields)]
        pub struct $name {
            $(
                #[serde(default, deserialize_with = "present", skip_serializing_if = "Option::is_none")]
                pub $nullable: Option<Option<$nullable_ty>>,
            )*
            $(
                #[serde(default, skip_serializing_if = "Option::is_none")]
                pub $not_null: Option<$not_null_ty>,
            )*
        }

        impl $name {
            /// Record with the fields which are set, keyed by the column names.
            pub fn to_record(&self) -> Record {
                let mut record = Record::new();
                $(
                    if let Some(value) = &self.$nullable {
                        record.insert(stringify!($nullable).to_string(), value.clone().map_or(DbValue::Null, DbValue::from));
                    }
                )*
                $(
                    if let Some(value) = &self.$not_null {
                        record.insert(stringify!($not_null).to_string(), DbValue::from(value.clone()));
                    }
                )*
                record
            }
        }
    };
}

fields_change! {
    /// Columns of `runs`, the times are in msec, start and finish since the stage start.
    /// `timems` is not computed from them, the caller has to set it too.
    RunFieldsChange {
        nullable {
            siid: i64,
            starttimems: i64,
            finishtimems: i64,
            timems: i64,
        }
        not_null {
            disqualifiedbyorganizer: bool,
            mispunch: bool,
            badcheck: bool,
            notstart: bool,
            notfinish: bool,
            overtime: bool,
            notcompeting: bool,
        }
    }
}

fields_change! {
    /// Columns of `competitors`.
    CompetitorFieldsChange {
        nullable {
            firstname: String,
            lastname: String,
            registration: String,
        }
        not_null {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use qxsql::sql::record_from_slice;
    use shvproto::RpcValue;

    fn parse(cpon: &str) -> Result<RunChange, String> {
        shvproto::from_rpcvalue(&RpcValue::from_cpon(cpon).unwrap()).map_err(|err| err.to_string())
    }

    #[test]
    fn null_clears_and_missing_keeps() {
        let change = parse(r#"{"run_id":1,"run":{"siid":null,"timems":5,"mispunch":false},"competitor":{"lastname":"Novak","registration":null}}"#).unwrap();
        assert_eq!(change.run.to_record(), record_from_slice(&[("siid", DbValue::Null), ("timems", 5.into()), ("mispunch", false.into())]));
        assert_eq!(change.competitor.to_record(), record_from_slice(&[("lastname", "Novak".into()), ("registration", DbValue::Null)]));

        let value = shvproto::to_rpcvalue(&change).unwrap();
        assert_eq!(shvproto::from_rpcvalue::<RunChange>(&value).unwrap(), change);

        let change = parse(r#"{"run_id":1}"#).unwrap();
        assert!(change.run.to_record().is_empty() && change.competitor.to_record().is_empty());
    }

    #[test]
    fn rejects_unknown_fields() {
        assert!(parse(r#"{"run_id":1,"run":{"stageid":2}}"#).is_err());
        assert!(parse(r#"{"run_id":1,"competitor":{"classid":2}}"#).is_err());
        assert!(parse(r#"{"run":{"siid":2}}"#).is_err());
    }

    #[test]
    fn rpc_type() {
        assert_eq!(RunChange::RPC_TYPE_STR, concat!(
            "{i:run_id,{i|n:siid,i|n:starttimems,i|n:finishtimems,i|n:timems,",
            "b|n:disqualifiedbyorganizer,b|n:mispunch,b|n:badcheck,b|n:notstart,b|n:notfinish,b|n:overtime,b|n:notcompeting}:run,",
            "{s|n:firstname,s|n:lastname,s|n:registration}:competitor,s|n:issuer}",
        ));
    }
}
