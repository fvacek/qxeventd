//! Import of events from ORIS, the information system of the Czech orienteering federation.
//!
//! Classes, clubs, entries and runner registrations are read from the IOF XML 3.0 exports, see <https://oris.ceskyorientak.cz/Exporty>
//! and <https://github.com/international-orienteering-federation/datastandard-v3>. The exports have neither
//! the event place nor the stages, these are read from the ORIS API `getEvent` method.
//!
//! Data are stored the same way as QuickEvent does it, so it can synchronize the event with ORIS later on.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::Duration;

use anyhow::{Context, anyhow, bail};
use async_sqlite::rusqlite::{Connection, params};
use chrono::{DateTime, NaiveDate, NaiveTime, TimeZone};
use chrono_tz::{Europe::Prague, Tz};
use futures::future::{try_join, try_join4, try_join_all};
use roxmltree::{Document, Node};
use serde_json::Value;

use crate::qe::{normalize_date, normalize_time};

pub const DEFAULT_ORIS_URL: &str = "https://oris.ceskyorientak.cz";

/// ORIS needs more than 20 seconds to export entries of a big event.
const HTTP_TIMEOUT: Duration = Duration::from_secs(120);
/// Entries of a big event have about 4 MB, registrations 9 MB.
const MAX_RESPONSE_SIZE: u64 = 64 * 1024 * 1024;

/// `importId` of competitors and runs of relays, ORIS has no ID for them, QuickEvent uses the same value.
const RELAY_LEG_IMPORT_ID: i64 = 2;

/// Everything imported from ORIS, it is downloaded and checked before the event is created.
#[derive(Debug)]
pub(crate) struct OrisImport {
    oris_id: i64,
    pub event: OrisEvent,
    classes: Vec<Class>,
    clubs: Vec<Club>,
    entries: Entries,
    registrations: Vec<Registration>,
}

/// The ORIS API `getEvent` result
#[derive(Debug, Default)]
pub(crate) struct OrisEvent {
    pub name: String,
    pub place: String,
    /// `YYYY-MM-DD`
    pub date: String,
    /// `HH:MM:SS`, `None` if it is not set in ORIS
    pub time: Option<String>,
    director: String,
    main_referee: String,
    sport_id: i64,
    discipline_id: i64,
    /// Starts of all the stages, a single stage event has one, `None` if the time is not set in ORIS.
    pub stage_starts: Vec<Option<DateTime<Tz>>>,
}

#[derive(Debug, Clone, PartialEq)]
struct Class {
    id: i64,
    name: String,
    /// 0 if it is not a relay class
    leg_count: usize,
}

#[derive(Debug, Clone, PartialEq)]
struct Club {
    id: i64,
    abbr: String,
    name: String,
}

#[derive(Debug, Default)]
struct Entries {
    persons: Vec<PersonEntry>,
    teams: Vec<TeamEntry>,
    /// Classes and clubs of the entries, usually they are in the class and club lists too.
    classes: Vec<Class>,
    clubs: Vec<Club>,
}

#[derive(Debug)]
struct PersonEntry {
    id: i64,
    class_id: i64,
    person: Person,
    /// Stages the person takes part in, all of them if empty
    races: BTreeSet<usize>,
}

#[derive(Debug)]
struct TeamEntry {
    id: i64,
    class_id: i64,
    /// Club abbreviation followed by the team number
    name: String,
    note: Option<String>,
    legs: Vec<(i64, Person)>,
}

/// Runner registered in the sport of the event
#[derive(Debug)]
struct Registration {
    /// ORIS user ID
    id: i64,
    /// IOC country code, unlike [`Person::country`]
    country_code: Option<String>,
    person: Person,
}

/// `Person` with `ControlCard` and `Extensions` of its entry
#[derive(Debug, Default, PartialEq)]
struct Person {
    first_name: String,
    last_name: String,
    registration: Option<String>,
    iof_id: Option<i64>,
    /// Name of the country, like QuickEvent stores it
    country: Option<String>,
    si_id: Option<i64>,
    rent_card: bool,
    note: Option<String>,
}

impl OrisImport {
    pub async fn download(base_url: &str, oris_id: i64) -> anyhow::Result<Self> {
        let base_url = base_url.trim_end_matches('/');
        // The first one, it fails if there is no such event.
        let (mut event, stage_ids) = download_event(base_url, oris_id).await?;
        let export_url = |agenda: &str| format!("{base_url}/ExportIOF30?agenda={agenda}");
        let stages = try_join_all(stage_ids.iter().map(|&id| download_event(base_url, id)));
        let ((classes, clubs, entries, registrations), stages) = try_join(
            try_join4(
                download(export_url(&format!("classes&comp={oris_id}")), parse_classes),
                download(export_url("clubs"), parse_clubs),
                download(export_url(&format!("entries&comp={oris_id}")), parse_entries),
                download(export_url(&format!("registration&sport={}&regonly=true", event.sport_id)), parse_registrations),
            ),
            stages,
        ).await?;
        if !stages.is_empty() {
            event.stage_starts = stages.into_iter().flat_map(|(stage, _)| stage.stage_starts).collect();
            if event.time.is_none() {
                event.time = event.stage_starts[0].map(|start| start.format("%H:%M:%S").to_string());
            }
        }
        Ok(Self { oris_id, event, classes, clubs, entries, registrations })
    }

    /// Writes the data to a new event DB, `conn` should be in a transaction.
    pub fn write_to_event_db(&self, conn: &Connection) -> anyhow::Result<()> {
        self.write_config(conn)?;
        self.write_classes(conn)?;
        self.write_clubs(conn)?;
        self.write_person_entries(conn)?;
        self.write_team_entries(conn)?;
        self.write_registrations(conn)?;
        Ok(())
    }

    /// Config values besides those in the event record
    fn write_config(&self, conn: &Connection) -> anyhow::Result<()> {
        let mut values = vec![
            ("event.importId".to_string(), self.oris_id.to_string(), "int"),
            ("event.sportId".to_string(), self.event.sport_id.to_string(), "int"),
            ("event.disciplineId".to_string(), self.event.discipline_id.to_string(), "int"),
            ("event.currentStageId".to_string(), "1".to_string(), "int"),
            ("event.director".to_string(), self.event.director.clone(), "QString"),
            ("event.mainReferee".to_string(), self.event.main_referee.clone(), "QString"),
        ];
        for (ix, start) in self.event.stage_starts.iter().enumerate() {
            if let Some(start) = start {
                values.push((crate::qe::stage_start_date_time_key(ix + 1), start.to_rfc3339(), "QDateTime"));
            }
        }
        let mut stmt = conn.prepare("INSERT INTO config (id, cvalue, ctype) VALUES (?1, ?2, ?3)")?;
        for (key, value, value_type) in values {
            stmt.execute(params![key, value, value_type])?;
        }
        Ok(())
    }

    fn write_classes(&self, conn: &Connection) -> anyhow::Result<()> {
        let mut insert_class = conn.prepare("INSERT INTO classes (id, name) VALUES (?1, ?2)")?;
        let mut insert_classdef = conn.prepare("INSERT INTO classdefs (classId, stageId, relayLegCount) VALUES (?1, ?2, ?3)")?;
        let mut ids = HashSet::new();
        for class in self.classes.iter().chain(&self.entries.classes).filter(|class| ids.insert(class.id)) {
            insert_class.execute(params![class.id, class.name])
                .with_context(|| format!("Cannot import class {}", class.name))?;
            let leg_count = (class.leg_count > 0).then_some(class.leg_count as i64);
            for stage_id in self.stage_ids() {
                insert_classdef.execute(params![class.id, stage_id as i64, leg_count])?;
            }
        }
        Ok(())
    }

    fn write_clubs(&self, conn: &Connection) -> anyhow::Result<()> {
        let mut stmt = conn.prepare("INSERT INTO clubs (name, abbr, importId) VALUES (?1, ?2, ?3)")?;
        let mut ids = HashSet::new();
        for club in self.clubs.iter().chain(&self.entries.clubs).filter(|club| ids.insert(club.id)) {
            stmt.execute(params![club.name, club.abbr, club.id])?;
        }
        Ok(())
    }

    fn write_person_entries(&self, conn: &Connection) -> anyhow::Result<()> {
        let mut insert_run = conn.prepare("INSERT INTO runs (competitorId, stageId, siId, isRunning, cardLent) VALUES (?1, ?2, ?3, ?4, ?5)")?;
        for PersonEntry { id, class_id, person, races } in &self.entries.persons {
            let competitor_id = insert_competitor(conn, person, *class_id, *id)?;
            // every competitor has a run in every stage
            for stage_id in self.stage_ids() {
                let is_running = races.is_empty() || races.contains(&stage_id);
                insert_run.execute(params![competitor_id, stage_id as i64, person.si_id, is_running, person.rent_card])?;
            }
        }
        Ok(())
    }

    fn write_team_entries(&self, conn: &Connection) -> anyhow::Result<()> {
        let mut insert_relay = conn.prepare("INSERT INTO relays (classId, club, name, note, importId) VALUES (?1, ?2, ?3, ?4, ?5)")?;
        let mut insert_run = conn.prepare("INSERT INTO runs (competitorId, stageId, relayId, leg, siId, cardLent, importId) VALUES (?1, 1, ?2, ?3, ?4, ?5, ?6)")?;
        for TeamEntry { id, class_id, name, note, legs } in &self.entries.teams {
            let (club, number) = name.split_at(name.char_indices().nth(3).map_or(name.len(), |(ix, _)| ix));
            let relay_id = insert_relay.insert(params![class_id, club.trim(), number.trim(), note, id])?;
            for (leg, person) in legs {
                let competitor_id = insert_competitor(conn, person, *class_id, RELAY_LEG_IMPORT_ID)?;
                insert_run.execute(params![competitor_id, relay_id, leg, person.si_id, person.rent_card, RELAY_LEG_IMPORT_ID])?;
            }
        }
        Ok(())
    }

    fn write_registrations(&self, conn: &Connection) -> anyhow::Result<()> {
        // the licence is not exported
        let mut stmt = conn.prepare(
            "INSERT INTO registrations (firstName, lastName, registration, clubAbbr, country, siId, importId)
             VALUES (?1, ?2, ?3, substr(?3, 1, 3), ?4, ?5, ?6)")?;
        for Registration { id, country_code, person } in &self.registrations {
            stmt.execute(params![person.first_name, person.last_name, person.registration, country_code, person.si_id, id])?;
        }
        Ok(())
    }

    fn stage_ids(&self) -> std::ops::RangeInclusive<usize> {
        1..=self.event.stage_starts.len()
    }
}

fn insert_competitor(conn: &Connection, person: &Person, class_id: i64, import_id: i64) -> anyhow::Result<i64> {
    let mut stmt = conn.prepare_cached(
        "INSERT INTO competitors (classId, firstName, lastName, registration, iofId, country, siId, note, importId)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)")?;
    Ok(stmt.insert(params![class_id, person.first_name, person.last_name, person.registration, person.iof_id, person.country,
        person.si_id, person.note, import_id])?)
}

/// Downloads `url` and parses the response, both in the blocking thread pool.
async fn download<T: Send + 'static>(url: String, parse: fn(&str) -> anyhow::Result<T>) -> anyhow::Result<T> {
    smol::unblock(move || {
        log::info!("Downloading {url}");
        let get = || -> Result<String, ureq::Error> {
            ureq::get(&url)
                .config().timeout_global(Some(HTTP_TIMEOUT)).build()
                .call()?
                .body_mut().with_config().limit(MAX_RESPONSE_SIZE).read_to_string()
        };
        // the message only, the source error is not shown to the client
        let body = get().map_err(|err| anyhow!("Cannot download {url}: {err}"))?;
        parse(&body).map_err(|err| anyhow!("Invalid ORIS response to {url}: {err:#}"))
    }).await
}

/// The event with IDs of its stages, these are ORIS events too, a single stage event has none.
async fn download_event(base_url: &str, oris_id: i64) -> anyhow::Result<(OrisEvent, Vec<i64>)> {
    download(format!("{base_url}/API/?format=json&method=getEvent&id={oris_id}"), parse_event).await
}

fn parse_event(json: &str) -> anyhow::Result<(OrisEvent, Vec<i64>)> {
    let response: Value = serde_json::from_str(json)?;
    let status = response["Status"].as_str().unwrap_or_default();
    if status != "OK" {
        bail!("{status}");
    }
    let data = &response["Data"];
    let string = |value: &Value| unescape_html(value.as_str().unwrap_or_default().trim());
    // numbers are sent as strings
    let int = |value: &Value| value.as_i64().or_else(|| value.as_str()?.trim().parse().ok()).unwrap_or_default();
    let full_name = |value: &Value| format!("{} {}", string(&value["FirstName"]), string(&value["LastName"])).trim().to_string();

    let date = data["Date"].as_str().and_then(normalize_date).context("Event has no date")?;
    let time = data["StartTime"].as_str().and_then(normalize_time);
    let stage_ids = (1..=int(&data["Stages"]))
        .map(|stage| match int(&data[format!("Stage{stage}")]) {
            0 => Err(anyhow!("Stage {stage} is missing")),
            id => Ok(id),
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let event = OrisEvent {
        name: string(&data["Name"]),
        place: string(&data["Place"]),
        stage_starts: vec![time.as_deref().and_then(|time| local_date_time(&date, time))],
        date,
        time,
        director: full_name(&data["Director"]),
        main_referee: full_name(&data["MainReferee"]),
        sport_id: int(&data["Sport"]["ID"]),
        discipline_id: int(&data["Discipline"]["ID"]),
    };
    Ok((event, stage_ids))
}

/// ORIS times are local times in Czechia.
fn local_date_time(date: &str, time: &str) -> Option<DateTime<Tz>> {
    Prague.from_local_datetime(&date.parse::<NaiveDate>().ok()?.and_time(time.parse::<NaiveTime>().ok()?)).earliest()
}

/// Texts in the ORIS JSON have HTML special characters escaped.
fn unescape_html(text: &str) -> String {
    text.replace("&#39;", "'").replace("&#039;", "'").replace("&quot;", "\"")
        .replace("&lt;", "<").replace("&gt;", ">")
        .replace("&amp;", "&")
}

/// Parses an IOF XML 3.0 message with the `root_name` root element.
fn parse_iof_xml<'a>(xml: &'a str, root_name: &str) -> anyhow::Result<Document<'a>> {
    // errors are sent as a plain text with the OK HTTP status
    if !xml.trim_start().starts_with('<') {
        bail!("{}", xml.trim().chars().take(200).collect::<String>());
    }
    let doc = Document::parse(xml)?;
    let name = doc.root_element().tag_name().name();
    if name != root_name {
        bail!("{root_name} expected, got {name}");
    }
    Ok(doc)
}

fn parse_classes(xml: &str) -> anyhow::Result<Vec<Class>> {
    let doc = parse_iof_xml(xml, "ClassList")?;
    children(doc.root_element(), "Class").map(parse_class).collect()
}

fn parse_clubs(xml: &str) -> anyhow::Result<Vec<Club>> {
    let doc = parse_iof_xml(xml, "OrganisationList")?;
    Ok(children(doc.root_element(), "Organisation").filter_map(parse_club).collect())
}

fn parse_entries(xml: &str) -> anyhow::Result<Entries> {
    let doc = parse_iof_xml(xml, "EntryList")?;
    let mut entries = Entries::default();
    let mut classes = HashMap::new();
    let mut clubs = HashMap::new();
    for entry in doc.root_element().children() {
        let name = entry.tag_name().name();
        if !matches!(name, "PersonEntry" | "TeamEntry") {
            continue;
        }
        let id = child_int(entry, "Id").with_context(|| format!("{name} has no ID"))?;
        let class = child(entry, "Class").with_context(|| format!("{name} {id} has no class")).and_then(parse_class)?;
        let class_id = class.id;
        classes.entry(class_id).or_insert(class);
        for club in children(entry, "Organisation").filter_map(parse_club) {
            clubs.entry(club.id).or_insert(club);
        }
        if name == "PersonEntry" {
            let races = children(entry, "RaceNumber").filter_map(|race| race.text()?.trim().parse().ok()).collect();
            let person = parse_person(entry).with_context(|| format!("{name} {id} has no person"))?;
            entries.persons.push(PersonEntry { id, class_id, person, races });
        } else {
            entries.teams.push(TeamEntry {
                id,
                class_id,
                name: child_text(entry, "Name").unwrap_or_default().to_string(),
                note: parse_note(entry),
                // a leg without a runner has no person
                legs: children(entry, "TeamEntryPerson")
                    .filter_map(|leg| Some((child_int(leg, "Leg")?, parse_person(leg)?)))
                    .collect(),
            });
        }
    }
    entries.classes = classes.into_values().collect();
    entries.clubs = clubs.into_values().collect();
    Ok(entries)
}

fn parse_registrations(xml: &str) -> anyhow::Result<Vec<Registration>> {
    let doc = parse_iof_xml(xml, "CompetitorList")?;
    children(doc.root_element(), "Competitor")
        .map(|competitor| {
            let person = parse_person(competitor).context("Competitor has no person")?;
            let node = child(competitor, "Person").context("Competitor has no person")?;
            let id = person_id(node, "ORIS").and_then(|id| id.parse().ok())
                .with_context(|| format!("Competitor {} {} has no ORIS ID", person.last_name, person.first_name))?;
            let country_code = child(node, "Nationality").and_then(|country| non_empty(country.attribute("code"))).map(str::to_string);
            Ok(Registration { id, country_code, person })
        })
        .collect()
}

fn parse_class(class: Node) -> anyhow::Result<Class> {
    Ok(Class {
        id: child_int(class, "Id").context("Class has no ID")?,
        name: child_text(class, "Name").context("Class has no name")?.to_string(),
        leg_count: children(class, "Leg").count(),
    })
}

/// `None` if the organisation has no ID or abbreviation, runners without a club have such one.
fn parse_club(organisation: Node) -> Option<Club> {
    Some(Club {
        id: child_int(organisation, "Id")?,
        abbr: child_text(child(organisation, "Extensions")?, "Abbreviation")?.to_string(),
        name: child_text(organisation, "Name").unwrap_or_default().to_string(),
    })
}

/// ID of the `Person` issued by `id_type`, e.g. `CZE` for the registration
fn person_id<'a, 'i: 'a>(person: Node<'a, 'i>, id_type: &str) -> Option<&'a str> {
    children(person, "Id")
        .find(|id| id.attribute("type") == Some(id_type))
        .and_then(|id| non_empty(id.text()))
}

/// Person of `PersonEntry`, `TeamEntryPerson` or `Competitor`
fn parse_person(entry: Node) -> Option<Person> {
    let person = child(entry, "Person")?;
    let name = |part: &str| child(person, "Name").and_then(|name| child_text(name, part)).unwrap_or_default().to_string();
    let card = child_text(entry, "ControlCard");
    let si_id = card.and_then(|card| card.parse::<i64>().ok()).filter(|&id| id > 0);
    let rent_card = card.is_some_and(|card| card.eq_ignore_ascii_case("Rent"));
    let mut note = parse_note(entry);
    if let Some(card) = card && si_id.is_none() && !rent_card && card != "0" {
        // do not lose a card number, which cannot be stored
        note = Some(format!("{} SI:{card}", note.unwrap_or_default()).trim().to_string());
    }
    Some(Person {
        first_name: name("Given"),
        last_name: name("Family"),
        registration: person_id(person, "CZE").map(str::to_string),
        iof_id: person_id(person, "IOF").and_then(|id| id.parse().ok()),
        country: child(person, "Nationality").and_then(|country| non_empty(country.text())).map(str::to_string),
        si_id,
        rent_card,
        note,
    })
}

/// Note and start request, formatted like QuickEvent does it
fn parse_note(entry: Node) -> Option<String> {
    let extensions = child(entry, "Extensions")?;
    let note = child_text(extensions, "Note").map(str::to_string);
    let requested_start = child_text(extensions, "RequestedStart").map(|start| format!("req. start: {start}"));
    let note = [note, requested_start].into_iter().flatten().collect::<Vec<_>>().join(" ");
    (!note.is_empty()).then_some(note)
}

/// Child elements by the local name, ORIS extensions are not in the namespace of the standard.
fn children<'a, 'i: 'a>(node: Node<'a, 'i>, name: &str) -> impl Iterator<Item = Node<'a, 'i>> {
    node.children().filter(move |child| child.is_element() && child.tag_name().name() == name)
}

fn child<'a, 'i: 'a>(node: Node<'a, 'i>, name: &str) -> Option<Node<'a, 'i>> {
    children(node, name).next()
}

/// Trimmed text of the child element, `None` if it is empty
fn child_text<'a, 'i: 'a>(node: Node<'a, 'i>, name: &str) -> Option<&'a str> {
    non_empty(child(node, name)?.text())
}

fn child_int(node: Node, name: &str) -> Option<i64> {
    child_text(node, name)?.parse().ok()
}

fn non_empty(text: Option<&str>) -> Option<&str> {
    text.map(str::trim).filter(|text| !text.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn person(entry: &str) -> Person {
        parse_person(Document::parse(entry).unwrap().root_element()).unwrap()
    }

    #[test]
    fn control_cards() {
        let with_card = |card: &str| person(&format!("<PersonEntry><Person/><ControlCard>{card}</ControlCard></PersonEntry>"));
        assert_eq!(with_card(" \t123 "), Person { si_id: Some(123), ..Default::default() });
        assert_eq!(with_card("Rent"), Person { rent_card: true, ..Default::default() });
        assert_eq!(with_card("0"), Person::default());
        assert_eq!(with_card("12 or 13"), Person { note: Some("SI:12 or 13".into()), ..Default::default() });
        assert_eq!(person("<PersonEntry><Person/></PersonEntry>"), Person::default());
    }

    #[test]
    fn notes() {
        let entry = r#"<PersonEntry><Person/><Extensions><Note xmlns="ex">hello</Note><RequestedStart xmlns="ex">early</RequestedStart></Extensions></PersonEntry>"#;
        assert_eq!(person(entry).note.as_deref(), Some("hello req. start: early"));
    }

    #[test]
    fn text_error_response() {
        assert_eq!(parse_classes("Žádný závod nebyl nalezen").unwrap_err().to_string(), "Žádný závod nebyl nalezen");
        assert!(parse_classes("<EntryList/>").is_err());
    }

    #[test]
    fn event_from_json() {
        let json = r#"{"Status":"OK","Data":{"Name":"A &amp; B","Place":"N 49&#39;","Date":"2026-07-05","StartTime":"10:30","Stages":"0","Stage1":"0",
            "Sport":{"ID":"1"},"Discipline":{"ID":"5"},"Director":{"FirstName":"Jan","LastName":"Novák"},"MainReferee":[]}}"#;
        let (event, stage_ids) = parse_event(json).unwrap();
        assert!(stage_ids.is_empty());
        assert_eq!((event.name.as_str(), event.place.as_str()), ("A & B", "N 49'"));
        assert_eq!(event.time.as_deref(), Some("10:30:00"));
        assert_eq!(event.stage_starts[0].unwrap().to_rfc3339(), "2026-07-05T10:30:00+02:00");
        assert_eq!((event.director.as_str(), event.main_referee.as_str()), ("Jan Novák", ""));
        assert_eq!((event.sport_id, event.discipline_id), (1, 5));

        assert_eq!(parse_event(r#"{"Status":"ID not valid","Data":[]}"#).unwrap_err().to_string(), "ID not valid");
    }
}
