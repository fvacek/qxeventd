//! Processing of read cards in the master event DB: a card is assigned to a run, checked against
//! the course of the run, and the run times, flags and laps are set.
//!
//! It mirrors QuickEvent `CardReaderPlugin`, `CardCheckerClassicCpp` and `CardCheckerFreeOrderCpp`,
//! so a card gives the same result whichever of them is the master.

use std::collections::HashMap;

use async_sqlite::rusqlite::{Connection, OptionalExtension, Row, params};
use chrono::{DateTime, FixedOffset, NaiveDateTime, Timelike};
use qxsql::sql::{DbValue, RecChng, Record, record_from_slice};
use qxsql::{RecId, RecOp, RecSqlCommand};

use crate::localdbsqlapi::exec_rec_command;
use crate::qe::stage_start_date_time_key;
use crate::qefeed::{ReadCard, SiMillis, SiPunch};

/// QuickEvent SI time of a card without the time.
const NO_SI_TIME: i64 = 0xEEEE;

/// Codes of controls, lower ones are starts, higher ones finishes, like in QuickEvent `CodeDef`.
const CONTROL_CODES: std::ops::RangeInclusive<i64> = 30..=899;
const FINISH_CODE: i64 = 900;

const HOUR_MS: i64 = 60 * 60 * 1000;

/// Writes the card readout of `stage`, assigns it to a run and updates the run.
/// If there is no run or course for it, just the card is written, with the reason in `runIdAssignError`.
/// It has to be called in a transaction. Returns the `cards` ID and the changes to be signaled,
/// `runlaps` are not among them, QuickEvent does not signal them either.
pub(crate) fn write_read_card(conn: &Connection, card: &ReadCard, stage: i64) -> anyhow::Result<(RecId, Vec<RecChng>)> {
    let mut writer = CardWriter { conn, config: CheckConfig::load(conn, stage)?, stage, changes: vec![] };
    let (run_id, error) = match writer.find_run(card)? {
        Ok(run_id) => (Some(run_id), writer.update_run_from_card(run_id, card)?),
        Err(error) => (None, Some(error)),
    };
    let mut record = read_card_record(card, stage);
    if let Some(run_id) = run_id {
        record.insert("runId".to_string(), run_id.into());
        record.insert("runIdAssignTS".to_string(), DbValue::current_timestamp());
    }
    if let Some(error) = error {
        record.insert("runIdAssignError".to_string(), error.into());
    }
    let card_id = writer.write(RecSqlCommand::Create { table: "cards".to_string(), record })?;
    Ok((card_id, writer.changes))
}

/// `cards` table record of the card readout, like QuickEvent CardReaderPlugin::saveCardToSql() makes it.
/// QuickEvent stores card times in seconds, `0xEEEE` if there is none, a punch as `[code, seconds, msec]`.
/// The whole card is stored as JSON in `data`.
fn read_card_record(card: &ReadCard, stage: i64) -> Record {
    let si_time = |time: Option<SiMillis>| time.map_or(NO_SI_TIME, |SiMillis(ms)| ms / 1000);
    let punches = card.punches.iter().map(|punch| [punch.code, punch.time.0 / 1000, punch.time.0 % 1000]).collect::<Vec<_>>();
    record_from_slice(&[
        ("stageId", stage.into()),
        ("stationNumber", 0.into()),
        ("siId", card.card_number.into()),
        ("checkTime", si_time(card.check_time).into()),
        ("startTime", si_time(card.start_time).into()),
        ("finishTime", si_time(card.finish_time).into()),
        ("punches", serde_json::to_string(&punches).unwrap_or_default().into()),
        ("data", serde_json::to_string(card).unwrap_or_default().into()),
    ])
}

/// Interval between two times on the SI 12 hour clock, `0..12` hours.
fn interval_12h(from_ms: i64, to_ms: i64) -> i64 {
    (to_ms - from_ms).rem_euclid(12 * HOUR_MS)
}

/// Time since the stage start, it can be up to an hour before it (check, forerunners, etc.).
fn since_stage_start(stage_start_ms: i64, time_ms: i64) -> i64 {
    interval_12h(stage_start_ms - HOUR_MS, time_ms) - HOUR_MS
}

fn whole_seconds(SiMillis(ms): SiMillis) -> i64 {
    ms - ms % 1000
}

/// Event DB date time, the one without an offset is in `offset`.
fn parse_date_time(value: &str, offset: Option<FixedOffset>) -> Option<DateTime<FixedOffset>> {
    DateTime::parse_from_rfc3339(value).ok().or_else(|| {
        let time = value.replacen(' ', "T", 1).parse::<NaiveDateTime>().ok()?;
        time.and_local_timezone(offset.unwrap_or(FixedOffset::east_opt(0)?)).single()
    })
}

/// Event config the card check depends on.
#[derive(Debug, Default)]
struct CheckConfig {
    is_relays: bool,
    is_free_order: bool,
    stage_start: Option<DateTime<FixedOffset>>,
    /// Card without a start punch must be checked at most this time before the start, if set.
    max_check_advance_ms: Option<i64>,
    /// Split times are rounded down to this before the lap times are computed.
    time_precision_ms: i64,
    start_gate_tolerance_ms: i64,
    finish_gate_tolerance_ms: i64,
}

impl CheckConfig {
    fn load(conn: &Connection, stage: i64) -> anyhow::Result<Self> {
        let config = conn.prepare("SELECT id, CAST(cvalue AS TEXT) FROM config WHERE id IS NOT NULL AND cvalue IS NOT NULL")?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<Result<HashMap<String, String>, _>>()?;
        let int = |key: &str| config.get(key).and_then(|value| value.trim().parse::<i64>().ok());
        let discipline = int("event.disciplineId").unwrap_or_default();
        let stage_start_key = stage_start_date_time_key(usize::try_from(stage)?);
        Ok(Self {
            // relays, teams, sprint relays
            is_relays: matches!(discipline, 5 | 6 | 15),
            is_free_order: discipline == 7,
            stage_start: config.get(&stage_start_key).and_then(|value| parse_date_time(value.trim(), None)),
            // the typo is in QuickEvent
            max_check_advance_ms: int("event.cardChechCheckTimeSec").filter(|sec| *sec > 0).map(|sec| sec * 1000),
            time_precision_ms: match int("event.timeMeasurementPrecision") {
                Some(1) => 100,
                Some(2) => 10,
                Some(3) => 1,
                _ => 1000,
            },
            start_gate_tolerance_ms: int("event.startGateToleranceMs").unwrap_or(3000),
            finish_gate_tolerance_ms: int("event.finishGateToleranceMs").unwrap_or(2000),
        })
    }

    /// Time of day of the stage start in whole seconds, midnight if it is not set.
    fn stage_start_ms(&self) -> i64 {
        self.stage_start.map_or(0, |start| i64::from(start.num_seconds_from_midnight()) * 1000)
    }
}

#[derive(Debug, Default)]
struct Run {
    relay_id: Option<i64>,
    leg: i64,
    /// Times are in msec since the stage start.
    start_ms: Option<i64>,
    finish_ms: Option<i64>,
    penalty_ms: Option<i64>,
    start_gate: Option<String>,
    finish_gate: Option<String>,
}

impl Run {
    /// Run time like QuickEvent RunsPlugin::computeStageTime() makes it,
    /// a gate time is used instead of the card one if they are close enough.
    fn time_ms(&self, config: &CheckConfig) -> Option<i64> {
        let gate_or = |gate: &Option<String>, card_ms: i64, tolerance_ms: i64| {
            config.stage_start
                .and_then(|start| Some((parse_date_time(gate.as_deref()?, Some(*start.offset()))? - start).num_milliseconds()))
                .filter(|gate_ms| (gate_ms - card_ms).abs() <= tolerance_ms)
                .unwrap_or(card_ms)
        };
        let start_ms = gate_or(&self.start_gate, self.start_ms?, config.start_gate_tolerance_ms);
        let finish_ms = gate_or(&self.finish_gate, self.finish_ms?, config.finish_gate_tolerance_ms);
        Some(finish_ms - start_ms + self.penalty_ms.unwrap_or(0))
    }
}

#[derive(Debug, Clone, PartialEq)]
struct Control {
    code: i64,
    alt_code: Option<i64>,
    /// The control does not work, it need not be punched.
    out_of_order: bool,
}

impl Control {
    fn is_punched_by(&self, punch: &SiPunch) -> bool {
        punch.code == self.code || Some(punch.code) == self.alt_code
    }
}

#[derive(Debug, Default)]
struct Course {
    controls: Vec<Control>,
    finish_code: i64,
}

/// `runlaps` record, times are in msec since the run start.
#[derive(Debug, PartialEq)]
struct Lap {
    position: i64,
    code: i64,
    split_ms: i64,
    lap_ms: i64,
}

/// Times are in msec since the stage start.
#[derive(Debug, Default, PartialEq)]
struct CheckedCard {
    check_ms: Option<i64>,
    /// `None` if it is not punched.
    start_ms: Option<i64>,
    finish_ms: Option<i64>,
    mispunch: bool,
    bad_check: bool,
    /// `(position, code)` of missing controls.
    missing: Vec<(usize, i64)>,
    laps: Vec<Lap>,
}

/// Checks the card, `start_list_ms` is the run start time used if there is no start punch.
fn check_card(card: &ReadCard, course: &Course, start_list_ms: Option<i64>, config: &CheckConfig) -> CheckedCard {
    let stage_start_ms = config.stage_start_ms();
    // SI start and check are in whole seconds in QuickEvent
    let check_ms = card.check_time.map(|time| since_stage_start(stage_start_ms, whole_seconds(time)));
    let punched_start_ms = card.start_time.map(|time| since_stage_start(stage_start_ms, whole_seconds(time)));
    let start_ms = punched_start_ms.or(start_list_ms).unwrap_or(0);
    let since_start = |time_ms: i64| interval_12h(stage_start_ms + start_ms, time_ms);
    let finish_split_ms = card.finish_time.map(|SiMillis(ms)| since_start(ms));

    let bad_check = punched_start_ms.is_none()
        && config.max_check_advance_ms.is_some_and(|max| check_ms.is_none_or(|check_ms| start_ms - check_ms > max));

    let (mut splits, missing) = if config.is_free_order {
        check_free_order(card, course)
    } else {
        check_classic(card, course)
    };
    for (_, split_ms) in &mut splits {
        *split_ms = split_ms.map(since_start);
    }
    splits.push((course.finish_code, finish_split_ms));

    CheckedCard {
        check_ms,
        start_ms: punched_start_ms,
        finish_ms: finish_split_ms.map(|split_ms| start_ms + split_ms),
        mispunch: !missing.is_empty(),
        bad_check,
        missing,
        laps: laps(&splits, config.time_precision_ms),
    }
}

/// Codes with times of day they were punched at, `None` if they were not, and missing controls.
type PunchedControls = (Vec<(i64, Option<i64>)>, Vec<(usize, i64)>);

/// The controls must be punched in the course order, other punches between them do not matter.
fn check_classic(card: &ReadCard, course: &Course) -> PunchedControls {
    let mut punches = card.punches.as_slice();
    let mut missing = vec![];
    let splits = course.controls.iter().enumerate().map(|(ix, control)| {
        let found = punches.iter().position(|punch| control.is_punched_by(punch));
        let time_ms = found.map(|punch_ix| punches[punch_ix].time.0);
        if let Some(punch_ix) = found {
            punches = &punches[punch_ix + 1..];
        } else if !control.out_of_order {
            missing.push((ix + 1, control.code));
        }
        (control.code, time_ms)
    }).collect();
    (splits, missing)
}

/// All the controls must be punched, in any order. The splits are in the order of punches.
fn check_free_order(card: &ReadCard, course: &Course) -> PunchedControls {
    let mut remaining: Vec<(usize, &Control)> = vec![];
    for (ix, control) in course.controls.iter().enumerate() {
        if !remaining.iter().any(|(_, other)| other.code == control.code) {
            remaining.push((ix + 1, control));
        }
    }
    let splits = card.punches.iter().filter_map(|punch| {
        let ix = remaining.iter().position(|(_, control)| control.is_punched_by(punch))?;
        Some((remaining.remove(ix).1.code, Some(punch.time.0)))
    }).collect();
    let missing = remaining.iter().filter(|(_, control)| !control.out_of_order).map(|(position, control)| (*position, control.code)).collect();
    (splits, missing)
}

/// Laps of the punched codes, the lap time after a missing one is not known, it is 0.
fn laps(splits: &[(i64, Option<i64>)], precision_ms: i64) -> Vec<Lap> {
    let mut previous = Some(0);
    let mut laps = vec![];
    for (ix, (code, split_ms)) in splits.iter().enumerate() {
        let split_ms = split_ms.filter(|ms| *ms > 0);
        let rounded_ms = split_ms.map(|ms| ms - ms % precision_ms);
        if let (Some(split_ms), Some(rounded_ms)) = (split_ms, rounded_ms) {
            let lap_ms = previous.map_or(0, |previous| rounded_ms - previous);
            laps.push(Lap { position: ix as i64 + 1, code: *code, split_ms, lap_ms });
        }
        previous = rounded_ms;
    }
    laps
}

struct CardWriter<'a> {
    conn: &'a Connection,
    config: CheckConfig,
    stage: i64,
    changes: Vec<RecChng>,
}

impl CardWriter<'_> {
    fn write(&mut self, command: RecSqlCommand) -> anyhow::Result<RecId> {
        let id = exec_rec_command(self.conn, &command)?;
        let (table, record, op) = match command {
            RecSqlCommand::Create { table, record } => (table, Some(record), RecOp::Insert),
            RecSqlCommand::Update { table, record, .. } => (table, Some(record), RecOp::Update),
            RecSqlCommand::Delete { table, .. } => (table, None, RecOp::Delete),
        };
        self.changes.push(RecChng { table, id: id.clone(), record, op, issuer: None });
        Ok(id)
    }

    fn update_run(&mut self, run_id: i64, fields: &[(&str, DbValue)]) -> anyhow::Result<()> {
        self.write(RecSqlCommand::Update { table: "runs".to_string(), id: run_id.into(), record: record_from_slice(fields), expected: None })?;
        Ok(())
    }

    /// Run the card belongs to, or the reason why it has to be assigned manually.
    fn find_run(&self, card: &ReadCard) -> anyhow::Result<Result<i64, String>> {
        let si_id = card.card_number;
        let finish_ms = card.finish_time.map(|time| since_stage_start(self.config.stage_start_ms(), whole_seconds(time)));
        // the same SI card can be used in more legs of a relay
        let mut stmt = self.conn.prepare("SELECT id, startTimeMs, finishTimeMs FROM runs WHERE stageId = ?1 AND siId = ?2 AND isRunning ORDER BY leg DESC, id")?;
        let runs = stmt.query_map([self.stage, si_id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect::<Result<Vec<(i64, Option<i64>, Option<i64>)>, _>>()?;
        let mut found = None;
        for (run_id, run_start_ms, run_finish_ms) in runs {
            if finish_ms.is_some_and(|finish_ms| run_start_ms.unwrap_or(0) > finish_ms) {
                // the run started after the card finished
                continue;
            }
            // the same card can be read again
            let is_other_finish = |run_finish_ms: i64| finish_ms.is_none_or(|finish_ms| run_finish_ms.div_euclid(1000) != finish_ms.div_euclid(1000));
            if run_finish_ms.is_some_and(|ms| ms > 0 && is_other_finish(ms)) {
                return Ok(Err(format!("Multiple reads of SI: {si_id} with different finish time, manual assign required")));
            }
            if let Some(other_id) = found.replace(run_id) {
                return Ok(Err(format!("More competitors with SI: {si_id}, run1 id: {other_id}, run2 id: {run_id}")));
            }
        }
        Ok(found.ok_or_else(|| format!("Cannot find competitor with SI: {si_id}")))
    }

    fn read_run(&self, run_id: i64) -> anyhow::Result<Run> {
        Ok(self.conn.query_row(
            "SELECT relayId, leg, startTimeMs, finishTimeMs, penaltyTimeMs, CAST(startGateTime AS TEXT), CAST(finishGateTime AS TEXT) FROM runs WHERE id = ?1",
            [run_id],
            |row| Ok(Run {
                relay_id: row.get(0)?,
                leg: row.get::<_, Option<i64>>(1)?.unwrap_or(0),
                start_ms: row.get(2)?,
                finish_ms: row.get(3)?,
                penalty_ms: row.get(4)?,
                start_gate: row.get(5)?,
                finish_gate: row.get(6)?,
            }))?)
    }

    /// `None` if the run has no course, or it is ambiguous.
    fn load_course(&self, run_id: i64) -> anyhow::Result<Option<Course>> {
        let query = if self.config.is_relays {
            // relay courses are named by the relay number and leg
            "SELECT courses.id FROM runs JOIN relays ON relays.id = runs.relayId \
                JOIN courses ON courses.name = relays.number || '.' || runs.leg WHERE runs.id = ?1"
        } else {
            // course of the run takes precedence over the one of its class
            "SELECT courses.id FROM runs LEFT JOIN competitors ON competitors.id = runs.competitorId \
                LEFT JOIN classdefs ON classdefs.classId = competitors.classId AND classdefs.stageId = runs.stageId \
                JOIN courses ON courses.id = COALESCE(NULLIF(runs.courseId, 0), classdefs.courseId) WHERE runs.id = ?1"
        };
        let course_ids = self.conn.prepare(query)?.query_map([run_id], |row| row.get(0))?.collect::<Result<Vec<i64>, _>>()?;
        let [course_id] = course_ids[..] else {
            return Ok(None);
        };
        let codes = self.conn.prepare("SELECT code, altCode, outOfOrder FROM coursecodes JOIN codes ON codes.id = coursecodes.codeId \
                WHERE courseId = ?1 AND code IS NOT NULL ORDER BY position")?
            .query_map([course_id], |row| Ok(Control {
                code: row.get(0)?,
                alt_code: row.get::<_, Option<i64>>(1)?.filter(|code| *code > 0),
                out_of_order: row.get(2)?,
            }))?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Some(Course {
            finish_code: codes.iter().rev().map(|control| control.code).find(|code| *code >= FINISH_CODE).unwrap_or(FINISH_CODE),
            controls: codes.into_iter().filter(|control| CONTROL_CODES.contains(&control.code)).collect(),
        }))
    }

    /// Checks the card and sets times, flags and laps of the run.
    /// Returns a note for the card, if there is something wrong with it.
    fn update_run_from_card(&mut self, run_id: i64, card: &ReadCard) -> anyhow::Result<Option<String>> {
        let Some(course) = self.load_course(run_id)? else {
            // the card cannot be checked, the run must not look like a correct one
            return Ok(Some("Cannot find course, card is not checked".to_string()));
        };
        let mut run = self.read_run(run_id)?;
        let original_finish_ms = run.finish_ms;
        let is_relay_leg = self.config.is_relays && run.relay_id.is_some();
        if is_relay_leg && run.leg > 1 && run.start_ms.unwrap_or(0) <= 0 {
            // the leg starts when the previous one finishes, 0 is not a valid handover time
            run.start_ms = self.leg_finish_ms(run.relay_id, run.leg - 1)?;
        }
        let checked = check_card(card, &course, run.start_ms, &self.config);
        run.start_ms = checked.start_ms.or(run.start_ms);
        run.finish_ms = checked.finish_ms;
        run.penalty_ms = None;
        self.update_run(run_id, &[
            ("checkTimeMs", int_or_null(checked.check_ms)),
            ("startTimeMs", int_or_null(run.start_ms)),
            ("finishTimeMs", int_or_null(run.finish_ms)),
            ("penaltyTimeMs", DbValue::Null),
            ("timeMs", int_or_null(run.time_ms(&self.config))),
            ("misPunch", checked.mispunch.into()),
            ("badCheck", checked.bad_check.into()),
            ("notStart", false.into()),
            ("notFinish", checked.finish_ms.is_none().into()),
        ])?;
        self.conn.execute("DELETE FROM runlaps WHERE runId = ?1", [run_id])?;
        let mut insert_lap = self.conn.prepare("INSERT INTO runlaps (runId, position, code, stpTimeMs, lapTimeMs) VALUES (?1, ?2, ?3, ?4, ?5)")?;
        for lap in &checked.laps {
            insert_lap.execute(params![run_id, lap.position, lap.code, lap.split_ms, lap.lap_ms])?;
        }
        if is_relay_leg {
            self.hand_over(&run, original_finish_ms)?;
        }
        let missing = checked.missing.iter().map(|(position, code)| format!("{position}-{code}")).collect::<Vec<_>>();
        Ok((!missing.is_empty()).then(|| format!("Missing codes: {}", missing.join(","))))
    }

    fn leg_finish_ms(&self, relay_id: Option<i64>, leg: i64) -> anyhow::Result<Option<i64>> {
        let finish_ms = self.conn.query_row("SELECT finishTimeMs FROM runs WHERE relayId = ?1 AND leg = ?2 ORDER BY id LIMIT 1", params![relay_id, leg], |row| row.get(0))
            .optional()?;
        Ok(finish_ms.flatten().filter(|ms: &i64| *ms > 0))
    }

    /// Starts the next relay leg at the finish of `run`, unless its start was set to another time,
    /// e.g. by a restart. The next leg is processed again if it is finished already, its card could be read before this one.
    fn hand_over(&mut self, run: &Run, original_finish_ms: Option<i64>) -> anyhow::Result<()> {
        let next_id = self.conn.query_row("SELECT id FROM runs WHERE relayId = ?1 AND leg = ?2 ORDER BY id LIMIT 1", params![run.relay_id, run.leg + 1], |row| row.get(0))
            .optional()?;
        let Some(next_id) = next_id else {
            return Ok(());
        };
        let mut next = self.read_run(next_id)?;
        let is_handover_changed = original_finish_ms.is_some_and(|ms| ms > 0)
            && next.start_ms == original_finish_ms
            && run.finish_ms != original_finish_ms;
        if next.start_ms.unwrap_or(0) > 0 && !is_handover_changed {
            return Ok(());
        }
        let handover_ms = run.finish_ms.filter(|ms| *ms > 0);
        if next.start_ms != handover_ms {
            next.start_ms = handover_ms;
            self.update_run(next_id, &[
                ("startTimeMs", int_or_null(handover_ms)),
                ("timeMs", int_or_null(next.time_ms(&self.config))),
            ])?;
        }
        if next.finish_ms.is_some_and(|ms| ms > 0) && let Some(card) = self.card_of_run(next_id)? {
            self.update_run_from_card(next_id, &card)?;
        }
        Ok(())
    }

    /// The card assigned to the run last.
    fn card_of_run(&self, run_id: i64) -> anyhow::Result<Option<ReadCard>> {
        Ok(self.conn.query_row(
            "SELECT siId, checkTime, startTime, finishTime, punches, data FROM cards WHERE runId = ?1 ORDER BY runIdAssignTS DESC, id DESC LIMIT 1",
            [run_id], card_from_row,
        ).optional()?)
    }
}

/// Card written by [`read_card_record`] or by QuickEvent, which has other data in `data`.
fn card_from_row(row: &Row) -> Result<ReadCard, async_sqlite::rusqlite::Error> {
    let data: Option<String> = row.get(5)?;
    if let Some(card) = data.and_then(|data| serde_json::from_str(&data).ok()) {
        return Ok(card);
    }
    let time = |ix: usize| Ok::<_, async_sqlite::rusqlite::Error>(row.get::<_, Option<i64>>(ix)?.filter(|sec| *sec != NO_SI_TIME).map(|sec| SiMillis(sec * 1000)));
    let punches: Option<String> = row.get(4)?;
    let punches: Vec<Vec<i64>> = punches.and_then(|punches| serde_json::from_str(&punches).ok()).unwrap_or_default();
    Ok(ReadCard {
        card_number: row.get(0)?,
        check_time: time(1)?,
        start_time: time(2)?,
        finish_time: time(3)?,
        punches: punches.iter().filter_map(|punch| {
            let (code, sec) = (*punch.first()?, *punch.get(1)?);
            Some(SiPunch { code, time: SiMillis(sec * 1000 + punch.get(2).unwrap_or(&0)) })
        }).collect(),
    })
}

fn int_or_null(value: Option<i64>) -> DbValue {
    value.map_or(DbValue::Null, DbValue::from)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eventdb::create_event_db_in_memory;

    /// 10:00:00
    const START: i64 = 10 * HOUR_MS;

    /// Stage starts at 10:00, course is 31, 32 (alternatively 132), 33.
    fn event_db(sql: &str) -> Connection {
        let conn = create_event_db_in_memory().unwrap();
        conn.execute_batch("
            INSERT INTO config (id, cvalue) VALUES ('stage.1.startDateTime', '2026-12-01T10:00:00+01:00');
            INSERT INTO codes (id, code, altCode) VALUES (1, 31, NULL), (2, 32, 132), (3, 33, NULL), (4, 11, NULL), (5, 901, NULL);
            INSERT INTO courses (id, name) VALUES (1, 'A'), (2, '7.1'), (3, '7.2');
            INSERT INTO coursecodes (courseId, position, codeId) VALUES (1, 0, 4), (1, 1, 1), (1, 2, 2), (1, 3, 3), (1, 4, 5), (2, 1, 1), (3, 1, 2);
            INSERT INTO classes (id, name) VALUES (1, 'H21');
            INSERT INTO classdefs (classId, stageId, courseId) VALUES (1, 1, 1);
            INSERT INTO competitors (id, classId) VALUES (1, 1), (2, 1);
            INSERT INTO runs (id, competitorId, stageId, siId, startTimeMs) VALUES (10, 1, 1, 777, 60000);
        ").unwrap();
        conn.execute_batch(sql).unwrap();
        conn
    }

    /// Times are in msec since 10:00.
    fn card(start: Option<i64>, finish: Option<i64>, punches: &[(i64, i64)]) -> ReadCard {
        let time = |ms: i64| SiMillis(START + ms);
        ReadCard {
            card_number: 777,
            check_time: None,
            start_time: start.map(time),
            finish_time: finish.map(time),
            punches: punches.iter().map(|(code, ms)| SiPunch { code: *code, time: time(*ms) }).collect(),
        }
    }

    const PUNCHES: &[(i64, i64)] = &[(31, 100_000), (32, 200_500), (33, 300_000)];

    /// Writes the card, returns `runId` and `runIdAssignError` of it.
    fn write(conn: &Connection, card: &ReadCard) -> (Option<i64>, Option<String>) {
        let (id, _) = write_read_card(conn, card, 1).unwrap();
        conn.query_row("SELECT runId, runIdAssignError FROM cards WHERE id = ?1", [id.as_int().unwrap()], |row| Ok((row.get(0)?, row.get(1)?))).unwrap()
    }

    /// Start, finish and run time.
    fn times(conn: &Connection, run_id: i64) -> (Option<i64>, Option<i64>, Option<i64>) {
        conn.query_row("SELECT startTimeMs, finishTimeMs, timeMs FROM runs WHERE id = ?1", [run_id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).unwrap()
    }

    /// `misPunch`, `notFinish`, `badCheck`, `notStart`
    fn flags(conn: &Connection, run_id: i64) -> [bool; 4] {
        conn.query_row("SELECT misPunch, notFinish, badCheck, notStart FROM runs WHERE id = ?1", [run_id], |row| Ok([row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?])).unwrap()
    }

    /// Position, code, split and lap time.
    fn run_laps(conn: &Connection, run_id: i64) -> Vec<[i64; 4]> {
        conn.prepare("SELECT position, code, stpTimeMs, lapTimeMs FROM runlaps WHERE runId = ?1 ORDER BY position").unwrap()
            .query_map([run_id], |row| Ok([row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?])).unwrap()
            .collect::<Result<_, _>>().unwrap()
    }

    #[test]
    fn correct_card() {
        let conn = event_db("UPDATE runs SET notStart = 1, penaltyTimeMs = 5");
        let (_, changes) = write_read_card(&conn, &card(None, Some(400_250), PUNCHES), 1).unwrap();
        assert_eq!(changes.iter().map(|change| change.table.as_str()).collect::<Vec<_>>(), ["runs", "cards"]);
        assert_eq!(times(&conn, 10), (Some(60_000), Some(400_250), Some(340_250)));
        assert_eq!(flags(&conn, 10), [false; 4]);
        // laps are from splits in whole seconds
        assert_eq!(run_laps(&conn, 10), [[1, 31, 40_000, 40_000], [2, 32, 140_500, 100_000], [3, 33, 240_000, 100_000], [4, 901, 340_250, 100_000]]);
        // the same card can be read again
        assert_eq!(write(&conn, &card(None, Some(400_250), PUNCHES)), (Some(10), None));
        assert_eq!(run_laps(&conn, 10).len(), 4);
        // punched start takes precedence over the start list
        let conn = event_db("");
        write(&conn, &card(Some(50_999), Some(400_000), PUNCHES));
        assert_eq!(times(&conn, 10), (Some(50_000), Some(400_000), Some(350_000)));
    }

    #[test]
    fn mispunch() {
        let conn = event_db("");
        // 32 is punched before 31 only, other codes do not matter
        let punches = [(32, 90_000), (31, 100_000), (99, 150_000), (33, 300_000)];
        assert_eq!(write(&conn, &card(None, Some(400_000), &punches)), (Some(10), Some("Missing codes: 2-32".to_string())));
        assert_eq!(times(&conn, 10), (Some(60_000), Some(400_000), Some(340_000)));
        assert_eq!(flags(&conn, 10), [true, false, false, false]);
        assert_eq!(run_laps(&conn, 10), [[1, 31, 40_000, 40_000], [3, 33, 240_000, 0], [4, 901, 340_000, 100_000]]);
        // it is not mispunch if the control does not work or the alternative code is punched
        for (sql, punches) in [("UPDATE codes SET outOfOrder = 1 WHERE code = 32", punches.to_vec()), ("", vec![(31, 1), (132, 2), (33, 3)])] {
            let conn = event_db(sql);
            assert_eq!(write(&conn, &card(None, Some(400_000), &punches)), (Some(10), None));
            assert_eq!(flags(&conn, 10), [false; 4]);
        }
        // order does not matter in a free order race
        let conn = event_db("INSERT INTO config (id, cvalue) VALUES ('event.disciplineId', '7')");
        write(&conn, &card(None, Some(400_000), &punches));
        assert_eq!(flags(&conn, 10), [false; 4]);
        let conn = event_db("INSERT INTO config (id, cvalue) VALUES ('event.disciplineId', '7')");
        assert_eq!(write(&conn, &card(None, Some(400_000), &punches[..3])).1.unwrap(), "Missing codes: 3-33");
        assert_eq!(flags(&conn, 10), [true, false, false, false]);
    }

    #[test]
    fn missing_finish() {
        let conn = event_db("");
        write(&conn, &card(None, None, PUNCHES));
        assert_eq!(times(&conn, 10), (Some(60_000), None, None));
        assert_eq!(flags(&conn, 10), [false, true, false, false]);
        assert_eq!(run_laps(&conn, 10).len(), 3);
    }

    #[test]
    fn late_check() {
        let check = |check: Option<i64>, start: Option<i64>| {
            let conn = event_db("INSERT INTO config (id, cvalue) VALUES ('event.cardChechCheckTimeSec', '120')");
            let mut card = card(start, Some(400_000), PUNCHES);
            card.check_time = check.map(|ms| SiMillis(START + ms));
            write(&conn, &card);
            flags(&conn, 10)[2]
        };
        assert!(check(None, None));
        assert!(!check(Some(-60_000), None));
        assert!(check(Some(-61_000), None));
        // the start punch is enough
        assert!(!check(None, Some(60_000)));
    }

    #[test]
    fn twelve_hour_clock() {
        // the finish after 13:00 is read as 1 AM from old cards
        let conn = event_db("");
        let mut card = card(None, None, &[]);
        card.finish_time = Some(SiMillis(HOUR_MS));
        write(&conn, &card);
        assert_eq!(times(&conn, 10).1, Some(3 * HOUR_MS));
    }

    #[test]
    fn gate_times() {
        // the start gate time is within the tolerance, the finish one is not
        let conn = event_db("UPDATE runs SET startGateTime = '2026-12-01T10:01:01.500', finishGateTime = '2026-12-01T10:10:00.000+01:00'");
        write(&conn, &card(None, Some(400_000), PUNCHES));
        assert_eq!(times(&conn, 10), (Some(60_000), Some(400_000), Some(338_500)));
    }

    #[test]
    fn card_not_assigned() {
        let check = |sql: &str, error: &str| {
            let conn = event_db(sql);
            let before = times(&conn, 10);
            let (run_id, assign_error) = write(&conn, &card(None, Some(400_000), PUNCHES));
            assert_eq!(run_id, None, "{sql}");
            assert!(assign_error.as_deref().unwrap().contains(error), "{sql}: {assign_error:?}");
            assert_eq!(times(&conn, 10), before);
        };
        check("UPDATE runs SET siId = 1", "Cannot find competitor");
        check("UPDATE runs SET isRunning = 0", "Cannot find competitor");
        check("UPDATE runs SET stageId = 2", "Cannot find competitor");
        check("UPDATE runs SET startTimeMs = 500000", "Cannot find competitor");
        check("UPDATE runs SET finishTimeMs = 300000", "different finish time");
        check("INSERT INTO runs (id, competitorId, stageId, siId) VALUES (11, 2, 1, 777)", "More competitors");
        // the one starting later is not a candidate
        let conn = event_db("INSERT INTO runs (id, competitorId, stageId, siId, startTimeMs) VALUES (11, 2, 1, 777, 500000)");
        assert_eq!(write(&conn, &card(None, Some(400_000), PUNCHES)), (Some(10), None));
    }

    #[test]
    fn run_without_course_is_not_changed() {
        let conn = event_db("UPDATE classdefs SET courseId = NULL");
        let (run_id, error) = write(&conn, &card(None, Some(400_000), PUNCHES));
        assert_eq!(run_id, Some(10));
        assert!(error.unwrap().contains("Cannot find course"));
        assert_eq!(times(&conn, 10), (Some(60_000), None, None));
        // the course can be set for the run only
        let conn = event_db("UPDATE classdefs SET courseId = NULL; UPDATE runs SET courseId = 1");
        assert_eq!(write(&conn, &card(None, Some(400_000), PUNCHES)), (Some(10), None));
    }

    #[test]
    fn relay_handover() {
        let relay = "INSERT INTO config (id, cvalue) VALUES ('event.disciplineId', '5');
            INSERT INTO relays (id, number) VALUES (1, 7);
            UPDATE runs SET relayId = 1, leg = 1, startTimeMs = 0;
            INSERT INTO runs (id, competitorId, stageId, siId, relayId, leg) VALUES (11, 2, 1, 888, 1, 2);";
        let first = card(None, Some(200_000), &[(31, 100_000)]);
        let second = ReadCard { card_number: 888, ..card(None, Some(500_000), &[(32, 300_000)]) };
        for cards in [[&first, &second], [&second, &first]] {
            let conn = event_db(relay);
            for card in cards {
                assert_eq!(write(&conn, card).1, None);
            }
            assert_eq!(times(&conn, 10), (Some(0), Some(200_000), Some(200_000)));
            assert_eq!(times(&conn, 11), (Some(200_000), Some(500_000), Some(300_000)));
            assert_eq!(run_laps(&conn, 11), [[1, 32, 100_000, 100_000], [2, 900, 300_000, 200_000]]);
        }
        // start of the next leg set to another time is kept
        let conn = event_db(&format!("{relay} UPDATE runs SET startTimeMs = 250000 WHERE id = 11"));
        write(&conn, &first);
        assert_eq!(times(&conn, 11), (Some(250_000), None, None));
    }
}
