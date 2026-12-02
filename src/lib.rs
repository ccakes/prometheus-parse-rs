use core::fmt;
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write;
use std::io;
use std::ops::Deref;
use std::str::FromStr;

use jiff::Timestamp;

#[derive(Clone, Debug)]
pub struct Scrape {
    pub docs: HashMap<String, String>,
    pub samples: Vec<Sample>,
}

impl Scrape {
    pub fn parse(lines: impl Iterator<Item = io::Result<String>>) -> io::Result<Self> {
        Self::parse_at(lines, Timestamp::now())
    }

    pub fn parse_at(
        lines: impl Iterator<Item = io::Result<String>>,
        sample_time: Timestamp,
    ) -> io::Result<Self> {
        let mut docs = HashMap::new();
        let mut types = HashMap::new();
        let mut aliases = HashMap::new();
        let mut buckets = HashMap::new();
        let mut samples = vec![];

        for read_line in lines {
            let line = read_line?;
            let (metric_name, labels, value, timestamp) = match LineInfo::parse(&line) {
                LineInfo::Doc { metric_name, doc } => {
                    let Some(doc) = unescape(doc, Escaping::Help) else {
                        continue;
                    };
                    docs.insert(metric_name.into_owned(), doc);
                    continue;
                }
                LineInfo::Type {
                    metric_name,
                    metric_alias,
                    sample_type,
                } => {
                    types.insert(metric_name.to_string(), sample_type);
                    if let Some(alias) = metric_alias {
                        aliases.insert(metric_name.into_owned(), alias.into_owned());
                    }
                    continue;
                }
                LineInfo::Sample {
                    metric_name,
                    labels,
                    value,
                    timestamp,
                } => (metric_name, labels, value, timestamp),
                _ => continue,
            };
            let metric_name: &str = &metric_name;
            let labels = match labels.map(Labels::parse) {
                Some(Some(labels)) => Some(labels),
                Some(None) => continue,
                None => None,
            };

            // Parse value or skip
            let Some(fvalue) = parse_golang_float(value) else {
                continue;
            };

            // Parse timestamp or use given sample time
            let timestamp = match timestamp.map(parse_timestamp) {
                Some(Some(timestamp)) => timestamp,
                Some(None) => continue,
                None => sample_time,
            };
            match (types.get(metric_name), labels) {
                (Some(SampleType::Histogram), Some(labels)) => {
                    if let Some((labels, lt)) = parse_bucket(labels, "le") {
                        let sample = buckets
                            .entry((metric_name.to_string(), labels.to_string()))
                            .or_insert_with(|| Sample {
                                metric: aliases
                                    .get(metric_name)
                                    .map(ToString::to_string)
                                    .unwrap_or_else(|| metric_name.to_string()),
                                labels,
                                value: Value::Histogram(vec![]),
                                timestamp,
                            });
                        sample.value.push_histogram(HistogramCount {
                            less_than: lt,
                            count: fvalue,
                        })
                    }
                }
                (Some(SampleType::Summary), Some(labels)) => {
                    if let Some((labels, q)) = parse_bucket(labels, "quantile") {
                        let sample = buckets
                            .entry((metric_name.to_string(), labels.to_string()))
                            .or_insert_with(|| Sample {
                                metric: metric_name.to_string(),
                                labels,
                                value: Value::Summary(vec![]),
                                timestamp,
                            });
                        sample.value.push_summary(SummaryCount {
                            quantile: q,
                            count: fvalue,
                        })
                    }
                }
                (ty, labels) => samples.push(Sample {
                    metric: metric_name.to_string(),
                    labels: labels.unwrap_or_default(),
                    value: match ty {
                        Some(SampleType::Counter) => Value::Counter(fvalue),
                        Some(SampleType::Gauge) => Value::Gauge(fvalue),
                        _ => Value::Untyped(fvalue),
                    },
                    timestamp,
                }),
            };
        }

        samples.extend(buckets.drain().map(|(_k, v)| v));
        Ok(Self { docs, samples })
    }
}

fn parse_timestamp(s: &str) -> Option<Timestamp> {
    let millis = s.parse::<i64>().ok()?;
    Timestamp::from_millisecond(millis).ok()
}

#[derive(Debug, Eq, PartialEq)]
enum LineInfo<'a> {
    Doc {
        metric_name: Cow<'a, str>,
        doc: &'a str,
    },
    Type {
        metric_name: Cow<'a, str>,
        metric_alias: Option<Cow<'a, str>>,
        sample_type: SampleType,
    },
    Sample {
        metric_name: Cow<'a, str>,
        labels: Option<&'a str>,
        value: &'a str,
        timestamp: Option<&'a str>,
    },
    Empty,
    Ignored,
}

impl<'a> LineInfo<'a> {
    fn parse(line: &'a str) -> Self {
        let line = line.trim();
        if line.is_empty() {
            return LineInfo::Empty;
        }

        match line.strip_prefix('#') {
            Some(comment) => LineInfo::parse_comment(Tokens(comment)),
            None => LineInfo::parse_sample(Tokens(line)),
        }
        .unwrap_or(LineInfo::Ignored)
    }

    fn parse_comment(mut tokens: Tokens<'a>) -> Option<Self> {
        let keyword = match tokens.next() {
            Some(Token::Whitespace) => tokens.next(),
            keyword => keyword,
        };

        let (Some(Token::Word(keyword)), Some(Token::Whitespace), Some(metric_name)) =
            (keyword, tokens.next(), tokens.next())
        else {
            return None;
        };

        let metric_name = match metric_name {
            Token::Word(name) if is_legacy_metric_name(name) => Cow::Borrowed(name),
            Token::Word(_) => return None,
            Token::Quoted(name) => Cow::Owned(unescape(name, Escaping::Quoted)?),
            Token::Whitespace | Token::Labels(_) | Token::Text(_) => return None,
        };

        match (keyword, tokens.next()) {
            ("HELP", Some(Token::Whitespace) | None) => Some(LineInfo::Doc {
                metric_name,
                doc: tokens.0,
            }),
            ("TYPE", Some(Token::Whitespace)) => {
                let (Some(Token::Word(sample_type)), None) = (tokens.next(), tokens.next()) else {
                    return None;
                };

                let sample_type = SampleType::parse(sample_type)?;
                let (metric_name, metric_alias) = match sample_type {
                    SampleType::Histogram => (
                        Cow::Owned(format!("{metric_name}_bucket")),
                        Some(metric_name),
                    ),
                    _ => (metric_name, None),
                };

                Some(LineInfo::Type {
                    metric_name,
                    metric_alias,
                    sample_type,
                })
            }
            _ => None,
        }
    }

    fn parse_sample(mut tokens: Tokens<'a>) -> Option<Self> {
        let (metric_name, labels) = match tokens.next() {
            Some(Token::Word(metric_name)) if is_legacy_metric_name(metric_name) => {
                let rest = tokens.0.trim_start();
                if !rest.starts_with('{') {
                    (Cow::Borrowed(metric_name), None)
                } else {
                    tokens.0 = rest;
                    let Some(Token::Labels(labels)) = tokens.next() else {
                        return None;
                    };
                    (Cow::Borrowed(metric_name), Some(labels))
                }
            }
            Some(Token::Labels(labels)) => split_quoted_metric_name(labels)?,
            Some(Token::Word(_) | Token::Whitespace | Token::Quoted(_) | Token::Text(_)) | None => {
                return None;
            }
        };

        let value = match tokens.next() {
            Some(Token::Whitespace) => tokens.next(),
            value => value,
        };

        let Some(Token::Word(value) | Token::Text(value)) = value else {
            return None;
        };

        let timestamp = match (tokens.next(), tokens.next(), tokens.next()) {
            (None, _, _) => None,
            (
                Some(Token::Whitespace),
                Some(Token::Word(timestamp) | Token::Text(timestamp)),
                None,
            ) => Some(timestamp),
            _ => return None,
        };

        Some(LineInfo::Sample {
            metric_name,
            labels,
            value,
            timestamp,
        })
    }
}

fn split_quoted_metric_name(labels: &str) -> Option<(Cow<'_, str>, Option<&str>)> {
    let (metric_name, labels) = match find_unquoted(labels, ',') {
        Some(end) => (&labels[..end], Some(&labels[end + 1..])),
        None => (labels, None),
    };

    let (metric_name, rest) = split_quoted(metric_name.trim())?;
    if !rest.is_empty() {
        return None;
    }

    Some((Cow::Owned(unescape(metric_name, Escaping::Quoted)?), labels))
}

fn is_legacy_metric_name(name: &str) -> bool {
    for (i, c) in name.char_indices() {
        if !(c.is_ascii_alphabetic() || c == '_' || c == ':' || (i > 0 && c.is_ascii_digit())) {
            return false;
        }
    }

    !name.is_empty()
}

struct Tokens<'a>(&'a str);

impl<'a> Tokens<'a> {
    fn take_while(&mut self, f: impl Fn(char) -> bool) -> &'a str {
        let mut end = self.0.len();
        for (i, c) in self.0.char_indices() {
            if !f(c) {
                end = i;
                break;
            }
        }

        let (taken, rest) = self.0.split_at(end);
        self.0 = rest;
        taken
    }
}

impl<'a> Iterator for Tokens<'a> {
    type Item = Token<'a>;

    fn next(&mut self) -> Option<Token<'a>> {
        let first = self.0.chars().next()?;
        if first.is_whitespace() {
            self.take_while(char::is_whitespace);
            return Some(Token::Whitespace);
        }

        if first == '{' {
            let Some(end) = find_unquoted(self.0, '}') else {
                return Some(Token::Text(self.take_while(|c| !c.is_whitespace())));
            };
            let labels = &self.0[1..end];
            self.0 = &self.0[end + 1..];
            return Some(Token::Labels(labels));
        }

        if first == '"' {
            let Some((quoted, rest)) = split_quoted(self.0) else {
                return Some(Token::Text(self.take_while(|c| !c.is_whitespace())));
            };
            self.0 = rest;
            return Some(Token::Quoted(quoted));
        }

        let text = self.take_while(|c| !c.is_whitespace() && c != '{');
        match text
            .trim_start_matches(|c: char| c.is_alphanumeric() || c == '_' || c == ':')
            .is_empty()
        {
            true => Some(Token::Word(text)),
            false => Some(Token::Text(text)),
        }
    }
}

enum Token<'a> {
    Whitespace,
    Word(&'a str),
    Labels(&'a str),
    Quoted(&'a str),
    Text(&'a str),
}

fn split_quoted(s: &str) -> Option<(&str, &str)> {
    let s = s.strip_prefix('"')?;
    let mut escaped = false;
    for (i, c) in s.char_indices() {
        match (escaped, c) {
            (true, _) => escaped = false,
            (false, '\\') => escaped = true,
            (false, '"') => return Some((&s[..i], &s[i + 1..])),
            (false, _) => {}
        }
    }

    None
}

fn find_unquoted(s: &str, target: char) -> Option<usize> {
    let mut quote = Quote::Outside;
    for (i, c) in s.char_indices() {
        quote = match (quote, c) {
            (Quote::Outside, c) if c == target => return Some(i),
            (Quote::Outside, '"') => Quote::Inside,
            (Quote::Outside, _) => Quote::Outside,
            (Quote::Inside, '"') => Quote::Outside,
            (Quote::Inside, '\\') => Quote::Escaped,
            (Quote::Inside, _) => Quote::Inside,
            (Quote::Escaped, _) => Quote::Inside,
        };
    }

    None
}

enum Quote {
    Outside,
    Inside,
    Escaped,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Sample {
    pub metric: String,
    pub value: Value,
    pub labels: Labels,
    pub timestamp: Timestamp,
}

fn parse_bucket(mut labels: Labels, label: &str) -> Option<(Labels, f64)> {
    let value = labels.0.remove(label)?;
    let value = parse_golang_float(&value)?;
    Some((labels, value))
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Labels(HashMap<String, String>);

impl Labels {
    fn parse(s: &str) -> Option<Self> {
        let mut labels = HashMap::new();
        let mut rest = Some(s);
        while let Some(s) = rest {
            let pair = match find_unquoted(s, ',') {
                Some(end) => {
                    rest = Some(&s[end + 1..]);
                    &s[..end]
                }
                None => {
                    rest = None;
                    s
                }
            };

            if rest.is_none() && pair.trim().is_empty() {
                break;
            }

            let (name, value) = match split_quoted(pair.trim_start()) {
                Some((name, rest)) => {
                    let value = rest.trim_start().strip_prefix('=')?;
                    (unescape(name, Escaping::Quoted)?, value)
                }
                None => {
                    let (name, value) = pair.split_once('=')?;
                    let name = name.trim();
                    if !is_legacy_label_name(name) {
                        return None;
                    }
                    (name.to_string(), value)
                }
            };

            if name.is_empty() {
                return None;
            }

            let (value, rest) = split_quoted(value.trim())?;
            if !rest.is_empty() {
                return None;
            }

            if labels
                .insert(name, unescape(value, Escaping::Quoted)?)
                .is_some()
            {
                return None;
            }
        }

        Some(Self(labels))
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(|x| x.as_str())
    }
}

impl fmt::Display for Labels {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        let sorted = self.iter().collect::<BTreeMap<_, _>>();
        for (i, (k, v)) in sorted.into_iter().enumerate() {
            if i > 0 {
                f.write_str(",")?;
            }

            match is_legacy_label_name(k) {
                true => f.write_str(k)?,
                false => write_quoted(f, k)?,
            }
            f.write_char('=')?;
            write_quoted(f, v)?;
        }
        Ok(())
    }
}

fn is_legacy_label_name(name: &str) -> bool {
    for (i, c) in name.char_indices() {
        if !(c.is_ascii_alphabetic() || c == '_' || (i > 0 && c.is_ascii_digit())) {
            return false;
        }
    }

    !name.is_empty()
}

fn write_quoted(f: &mut fmt::Formatter<'_>, s: &str) -> fmt::Result {
    f.write_char('"')?;
    for c in s.chars() {
        match c {
            '\\' => f.write_str(r"\\")?,
            '"' => f.write_str(r#"\""#)?,
            '\n' => f.write_str(r"\n")?,
            c => f.write_char(c)?,
        }
    }
    f.write_char('"')
}

impl Deref for Labels {
    type Target = HashMap<String, String>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

fn unescape(s: &str, escaping: Escaping) -> Option<String> {
    let mut unescaped = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            unescaped.push(c);
            continue;
        }

        match (chars.next(), escaping) {
            (Some('n'), _) => unescaped.push('\n'),
            (Some('\\'), _) => unescaped.push('\\'),
            (Some('"'), Escaping::Quoted) => unescaped.push('"'),
            (Some(c), Escaping::Help) => {
                unescaped.push('\\');
                unescaped.push(c);
            }
            (None, Escaping::Help) => unescaped.push('\\'),
            (Some(_) | None, Escaping::Quoted) => return None,
        }
    }

    Some(unescaped)
}

#[derive(Clone, Copy)]
enum Escaping {
    Quoted,
    Help,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Counter(f64),
    Gauge(f64),
    Histogram(Vec<HistogramCount>),
    Summary(Vec<SummaryCount>),
    Untyped(f64),
}

impl Value {
    fn push_histogram(&mut self, h: HistogramCount) {
        if let Self::Histogram(hs) = self {
            hs.push(h)
        }
    }

    fn push_summary(&mut self, s: SummaryCount) {
        if let Self::Summary(ss) = self {
            ss.push(s)
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct HistogramCount {
    pub less_than: f64,
    pub count: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SummaryCount {
    pub quantile: f64,
    pub count: f64,
}

#[derive(Debug, Eq, PartialEq, Clone, Copy)]
enum SampleType {
    Counter,
    Gauge,
    Histogram,
    Summary,
    Untyped,
}

impl SampleType {
    fn parse(s: &str) -> Option<Self> {
        match s {
            "counter" => Some(Self::Counter),
            "gauge" => Some(Self::Gauge),
            "histogram" => Some(Self::Histogram),
            "summary" => Some(Self::Summary),
            "untyped" => Some(Self::Untyped),
            _ => None,
        }
    }
}

fn parse_golang_float(s: &str) -> Option<f64> {
    if let Ok(value) = f64::from_str(s) {
        if value.is_nan() && s.starts_with(['+', '-']) {
            return None;
        }
        return Some(value);
    }

    // Try parsing a hexadecimal floating-point number
    let (negative, s) = match s.strip_prefix('-') {
        Some(s) => (true, s),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };

    let s = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X"))?;
    let (mantissa, exponent) = s.split_once(['p', 'P'])?;
    let mut exponent = i64::from(exponent.parse::<i32>().ok()?);

    let mut bits = 0u64;
    let mut sticky = false;
    let mut digits = 0;
    let mut fraction = false;
    for c in mantissa.chars() {
        if c == '.' && !fraction {
            fraction = true;
            continue;
        }

        let digit = u64::from(c.to_digit(16)?);
        digits += 1;
        if bits >> 60 == 0 {
            bits = bits << 4 | digit;
            if fraction {
                exponent -= 4;
            }
        } else {
            sticky |= digit != 0;
            if !fraction {
                exponent += 4;
            }
        }
    }

    if digits == 0 {
        return None;
    }

    let sign = u64::from(negative) << 63;
    if bits == 0 {
        return Some(f64::from_bits(sign));
    }

    let shift = bits.leading_zeros();
    let bits = bits << shift;
    let exponent = exponent - i64::from(shift) + 63;
    if exponent > 1023 {
        return Some(f64::from_bits(sign | f64::INFINITY.to_bits()));
    }

    let drop = match exponent >= -1022 {
        true => 11,
        false => (11 - 1022 - exponent).min(65) as u32,
    };

    let bits = u128::from(bits);
    let kept = bits >> drop;
    let rest = bits & ((1 << drop) - 1);
    let half = 1 << (drop - 1);
    let kept = match rest > half || (rest == half && (sticky || kept & 1 == 1)) {
        true => kept + 1,
        false => kept,
    } as u64;

    if exponent < -1022 {
        return Some(f64::from_bits(sign | kept));
    }

    let (kept, exponent) = match kept == 1 << 53 {
        true => (kept >> 1, exponent + 1),
        false => (kept, exponent),
    };

    if exponent > 1023 {
        return Some(f64::from_bits(sign | f64::INFINITY.to_bits()));
    }

    let bits = (((exponent + 1023) as u64) << 52) | (kept & ((1 << 52) - 1));
    Some(f64::from_bits(sign | bits))
}

#[cfg(test)]
mod tests {
    use std::io::BufRead;

    use super::*;

    #[test]
    fn test_lineinfo_parse() {
        assert_eq!(
            LineInfo::parse("foo 2"),
            LineInfo::Sample {
                metric_name: "foo".into(),
                value: "2",
                labels: None,
                timestamp: None,
            }
        );
        assert_eq!(
            LineInfo::parse("foo wtf -1"),
            LineInfo::Sample {
                metric_name: "foo".into(),
                value: "wtf",
                labels: None,
                timestamp: Some("-1"),
            }
        );
        assert_eq!(LineInfo::parse("foo=2"), LineInfo::Ignored,);
        assert_eq!(LineInfo::parse("foo"), LineInfo::Ignored);
        assert_eq!(
            LineInfo::parse("foo{} 2"),
            LineInfo::Sample {
                metric_name: "foo".into(),
                value: "2",
                labels: Some(""),
                timestamp: None,
            }
        );
        assert_eq!(
            LineInfo::parse("foo{bar=baz}2 1543182234"),
            LineInfo::Sample {
                metric_name: "foo".into(),
                value: "2",
                labels: Some("bar=baz"),
                timestamp: Some("1543182234"),
            }
        );
        assert_eq!(
            LineInfo::parse("foo{bar=baz}{quux=nonce} 2"),
            LineInfo::Ignored
        );
        assert_eq!(LineInfo::parse("foo{bar=baz 2"), LineInfo::Ignored);
        assert_eq!(
            LineInfo::parse("foo \t{bar=\"baz\"} 2 1543182234"),
            LineInfo::Sample {
                metric_name: "foo".into(),
                value: "2",
                labels: Some("bar=\"baz\""),
                timestamp: Some("1543182234"),
            }
        );
        assert_eq!(LineInfo::parse("foo {bar=\"baz\"}"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("foo 2{bar}"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("foo 2 1543182234{"), LineInfo::Ignored);
        assert_eq!(
            LineInfo::parse("foo{bar=\"baz quux\"} 2"),
            LineInfo::Sample {
                metric_name: "foo".into(),
                value: "2",
                labels: Some("bar=\"baz quux\""),
                timestamp: None,
            }
        );
        assert_eq!(
            LineInfo::parse(r#"foo{route="/users/{id}",q="}\"}"} 2"#),
            LineInfo::Sample {
                metric_name: "foo".into(),
                value: "2",
                labels: Some(r#"route="/users/{id}",q="}\"}""#),
                timestamp: None,
            }
        );
        assert_eq!(
            LineInfo::parse("foo{bar=baz}\t2  1543182234\t"),
            LineInfo::Sample {
                metric_name: "foo".into(),
                value: "2",
                labels: Some("bar=baz"),
                timestamp: Some("1543182234"),
            }
        );
        assert_eq!(
            LineInfo::parse("foo{bar=baz} 2 1543182234 trailing"),
            LineInfo::Ignored
        );
        assert_eq!(LineInfo::parse("foo 2 1543182234 5"), LineInfo::Ignored);
        assert_eq!(
            LineInfo::parse("foo 2 1543182234"),
            LineInfo::Sample {
                metric_name: "foo".into(),
                value: "2",
                labels: None,
                timestamp: Some("1543182234"),
            }
        );
        assert_eq!(
            LineInfo::parse("foo{bar=baz} 2 1543182234"),
            LineInfo::Sample {
                metric_name: "foo".into(),
                value: "2",
                labels: Some("bar=baz"),
                timestamp: Some("1543182234"),
            }
        );
        assert_eq!(
            LineInfo::parse("foo{bar=baz,quux=nonce} 2 1543182234"),
            LineInfo::Sample {
                metric_name: "foo".into(),
                value: "2",
                labels: Some("bar=baz,quux=nonce"),
                timestamp: Some("1543182234"),
            }
        );
        assert_eq!(
            LineInfo::parse("# HELP foo this is a docstring"),
            LineInfo::Doc {
                metric_name: "foo".into(),
                doc: "this is a docstring"
            },
        );
        assert_eq!(
            LineInfo::parse("#\tHELP  foo \t this is a docstring"),
            LineInfo::Doc {
                metric_name: "foo".into(),
                doc: "this is a docstring"
            },
        );
        assert_eq!(
            LineInfo::parse("# HELP foo"),
            LineInfo::Doc {
                metric_name: "foo".into(),
                doc: "",
            },
        );
        assert_eq!(
            LineInfo::parse("#HELP foo doc"),
            LineInfo::Doc {
                metric_name: "foo".into(),
                doc: "doc",
            },
        );
        assert_eq!(
            LineInfo::parse("#TYPE foo gauge"),
            LineInfo::Type {
                metric_name: "foo".into(),
                metric_alias: None,
                sample_type: SampleType::Gauge,
            },
        );
        assert_eq!(LineInfo::parse("#HELPER foo doc"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("#"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("# HELPER foo doc"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("# HELP foo{} doc"), LineInfo::Ignored);
        assert_eq!(
            LineInfo::parse("# TYPE foobar untyped"),
            LineInfo::Type {
                metric_name: Cow::Borrowed("foobar"),
                metric_alias: None,
                sample_type: SampleType::Untyped,
            },
        );
        assert_eq!(LineInfo::parse("# TYPE foobar bazquux"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("# TYPE foobar COUNTER"), LineInfo::Ignored);
        assert_eq!(
            LineInfo::parse("#\tTYPE  foo \t histogram"),
            LineInfo::Type {
                metric_name: Cow::Borrowed("foo_bucket"),
                metric_alias: Some("foo".into()),
                sample_type: SampleType::Histogram,
            },
        );
        assert_eq!(
            LineInfo::parse("# TYPE foo counter trailing"),
            LineInfo::Ignored
        );
        assert_eq!(
            LineInfo::parse("# TYPE foo counter\t"),
            LineInfo::Type {
                metric_name: Cow::Borrowed("foo"),
                metric_alias: None,
                sample_type: SampleType::Counter,
            },
        );
        assert_eq!(LineInfo::parse("# TYPE foo counter-ish"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("# TYPE foo"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("# TYPE foo -counter"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("# a comment"), LineInfo::Ignored);
        assert_eq!(
            LineInfo::parse(r#"{"my.dotted.metric", "error.message"="Not Found"} 1"#),
            LineInfo::Sample {
                metric_name: "my.dotted.metric".into(),
                value: "1",
                labels: Some(r#" "error.message"="Not Found""#),
                timestamp: None,
            }
        );
        assert_eq!(
            LineInfo::parse(r#"{ "quoted \"name\", with comma" }2 1543182234"#),
            LineInfo::Sample {
                metric_name: r#"quoted "name", with comma"#.into(),
                value: "2",
                labels: None,
                timestamp: Some("1543182234"),
            }
        );
        assert_eq!(LineInfo::parse(r#"{bar="baz"} 1"#), LineInfo::Ignored);
        assert_eq!(LineInfo::parse(r#"{"bar"="baz"} 1"#), LineInfo::Ignored);
        assert_eq!(LineInfo::parse(r#"{"unterminated} 1"#), LineInfo::Ignored);
        assert_eq!(LineInfo::parse(r#""foo" 1"#), LineInfo::Ignored);
        assert_eq!(
            LineInfo::parse(r#"# HELP "my.dotted metric" Help \"text\""#),
            LineInfo::Doc {
                metric_name: "my.dotted metric".into(),
                doc: r#"Help \"text\""#,
            }
        );
        assert_eq!(
            LineInfo::parse(r#"# TYPE "my.histogram" histogram"#),
            LineInfo::Type {
                metric_name: "my.histogram_bucket".into(),
                metric_alias: Some("my.histogram".into()),
                sample_type: SampleType::Histogram,
            },
        );
        assert_eq!(LineInfo::parse(r#"# HELP "foo"bar doc"#), LineInfo::Ignored);
        assert_eq!(
            LineInfo::parse(r#"# HELP "foo\tbar" doc"#),
            LineInfo::Ignored
        );
        assert_eq!(LineInfo::parse(r#"{"foo\tbar"} 1"#), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("1foo 1"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("métrique 1"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("# HELP 1foo doc"), LineInfo::Ignored);
        assert_eq!(
            LineInfo::parse("# TYPE métrique counter"),
            LineInfo::Ignored
        );
        assert_eq!(
            LineInfo::parse(":foo_1 1"),
            LineInfo::Sample {
                metric_name: ":foo_1".into(),
                value: "1",
                labels: None,
                timestamp: None,
            }
        );
        assert_eq!(
            LineInfo::parse("job:http_requests:rate5m{job=\"api\"} 2.5"),
            LineInfo::Sample {
                metric_name: "job:http_requests:rate5m".into(),
                value: "2.5",
                labels: Some("job=\"api\""),
                timestamp: None,
            }
        );
        assert_eq!(
            LineInfo::parse("# HELP job:http_requests:rate5m Request rate"),
            LineInfo::Doc {
                metric_name: "job:http_requests:rate5m".into(),
                doc: "Request rate",
            }
        );
        assert_eq!(
            LineInfo::parse("# TYPE job:http_requests:rate5m gauge"),
            LineInfo::Type {
                metric_name: Cow::Borrowed("job:http_requests:rate5m"),
                metric_alias: None,
                sample_type: SampleType::Gauge,
            },
        );
    }

    fn pair_to_string(pair: &(&str, &str)) -> (String, String) {
        (pair.0.to_string(), pair.1.to_string())
    }

    #[test]
    fn test_labels_parse() {
        assert_eq!(
            Labels::parse(r#"foo="bar","#),
            Some(Labels(
                [("foo", "bar")].iter().map(pair_to_string).collect()
            ))
        );
        assert_eq!(
            Labels::parse(r#"foo="bar""#),
            Some(Labels(
                [("foo", "bar")].iter().map(pair_to_string).collect()
            ))
        );
        assert_eq!(
            Labels::parse(r#"foo="bar",baz="quux""#),
            Some(Labels(
                [("foo", "bar"), ("baz", "quux")]
                    .iter()
                    .map(pair_to_string)
                    .collect()
            ))
        );
        assert_eq!(
            Labels::parse(r#"foo="foo bar",baz="baz quux""#),
            Some(Labels(
                [("foo", "foo bar"), ("baz", "baz quux")]
                    .iter()
                    .map(pair_to_string)
                    .collect()
            ))
        );
        assert_eq!(Labels::parse(""), Some(Labels(HashMap::new())));
        assert_eq!(Labels::parse(" "), Some(Labels(HashMap::new())));
        assert_eq!(
            Labels::parse(r#"a="x,y=z}" , b = "q\"\\\n""#),
            Some(Labels(
                [("a", "x,y=z}"), ("b", "q\"\\\n")]
                    .iter()
                    .map(pair_to_string)
                    .collect()
            ))
        );

        assert_eq!(
            Labels::parse(r#""error.message"="Not Found", "a=b,c" = "d","\"q\""="e""#),
            Some(Labels(
                [
                    ("error.message", "Not Found"),
                    ("a=b,c", "d"),
                    ("\"q\"", "e")
                ]
                .iter()
                .map(pair_to_string)
                .collect()
            ))
        );

        for invalid in [
            "foo=bar",
            r#"foo=bar""#,
            r#"foo="bar"#,
            r#"foo="bar"baz"#,
            r#"foo="bar" "baz""#,
            r#"foo="bar\""#,
            r#",foo="bar""#,
            r#"=,foo="bar","#,
            r#"foo="bar",,"#,
            r#"foo="\t""#,
            r#"foo="bar\x""#,
            r#""foo\tbar"="baz""#,
            r#"foo="1",foo="2""#,
            r#"foo="1","foo"="2""#,
            r#"1foo="bar""#,
            r#"foo:bar="baz""#,
            r#"foo-bar="baz""#,
            r#"föo="bar""#,
            ",",
            "===",
            "foo",
            r#"foo="bar",baz"#,
            r#"="bar""#,
            r#""foo"bar="baz""#,
            r#"""="bar""#,
        ] {
            assert_eq!(Labels::parse(invalid), None, "{invalid}");
        }

        let labels = Labels::parse(r#""error.message"="x","1a"="y",_b2="z""#).unwrap();
        assert_eq!(
            labels.to_string(),
            r#""1a"="y",_b2="z","error.message"="x""#
        );
        assert_eq!(Labels::parse(&labels.to_string()), Some(labels));

        let labels = Labels::parse(r#"a="x\",b=\"y",b="\\\n""#).unwrap();
        assert_eq!(labels.get("a"), Some(r#"x",b="y"#));
        assert_eq!(labels.to_string(), r#"a="x\",b=\"y",b="\\\n""#);
        assert_eq!(Labels::parse(&labels.to_string()), Some(labels));
    }

    #[test]
    fn test_parse_invalid_lines() {
        for line in [
            r#"foo{,a="b"} 1"#,
            r#"foo{a="b",,} 1"#,
            r#"foo{a} 1"#,
            r#"foo{="b"} 1"#,
            r#"foo{a=b} 1"#,
            r#"foo{a="b"c} 1"#,
            r#"foo{a="\t"} 1"#,
            r#"{"foo\tbar"} 1"#,
            r#"foo{a="1",b="2",a="3"} 1"#,
            "1foo 1",
            "métrique 1",
            r#"foo{a:b="c"} 1"#,
            "foo -NaN",
            "foo 1 abc",
            "foo 1 1.5",
            "foo 1 0x10",
            "foo 1 99999999999999999999",
            "foo 1 9223372036854775807",
        ] {
            let lines = [Ok(line.to_owned())].into_iter();
            let s = Scrape::parse(lines).unwrap();
            assert!(s.samples.is_empty(), "{line}: {:?}", s.samples);
        }

        let scrape = r#"
# TYPE h histogram
h_bucket{le="1",,} 1
h_bucket{le="+Inf"} 2
"#;
        let br = io::BufReader::new(scrape.as_bytes());
        let s = Scrape::parse(br.lines()).unwrap();
        assert_eq!(s.samples.len(), 1);
        assert_eq!(
            s.samples[0].value,
            Value::Histogram(vec![HistogramCount {
                less_than: f64::INFINITY,
                count: 2f64,
            }])
        );
    }

    #[test]
    fn test_parse_utf8_names() {
        let scrape = r#"
# HELP "my.dotted.metric" A metric with dots
# TYPE "my.dotted.metric" counter
{"my.dotted.metric", "error.message"="Not Found"} 1
# TYPE "my.histogram" histogram
{"my.histogram_bucket", "le"="1", "service.name"="a"} 2
{"my.histogram_bucket","service.name"="a",le="+Inf"} 3
"#;
        let br = io::BufReader::new(scrape.as_bytes());
        let s = Scrape::parse(br.lines()).unwrap();
        assert_eq!(s.samples.len(), 2);
        assert_eq!(
            s.docs.get("my.dotted.metric").map(String::as_str),
            Some("A metric with dots")
        );

        let mut samples = HashMap::new();
        for sample in &s.samples {
            samples.insert(sample.metric.as_str(), sample);
        }

        let counter = samples["my.dotted.metric"];
        assert_eq!(counter.value, Value::Counter(1f64));
        assert_eq!(counter.labels.get("error.message"), Some("Not Found"));

        let histogram = samples["my.histogram"];
        assert_eq!(histogram.labels.get("service.name"), Some("a"));
        assert_eq!(
            histogram.value,
            Value::Histogram(vec![
                HistogramCount {
                    less_than: 1f64,
                    count: 2f64,
                },
                HistogramCount {
                    less_than: f64::INFINITY,
                    count: 3f64,
                },
            ])
        );
    }

    #[test]
    fn test_parse_float() {
        assert_eq!(parse_golang_float("1.5"), Some(1.5));
        assert_eq!(parse_golang_float("-Inf"), Some(f64::NEG_INFINITY));
        assert!(parse_golang_float("NaN").unwrap().is_nan());

        assert_eq!(parse_golang_float("0x1p-2"), Some(0.25));
        assert_eq!(parse_golang_float("0X1P+2"), Some(4.0));
        assert_eq!(parse_golang_float("-0x1.8p1"), Some(-3.0));
        assert_eq!(parse_golang_float("+0x10p-4"), Some(1.0));
        assert_eq!(parse_golang_float("0x.8p1"), Some(1.0));
        assert_eq!(parse_golang_float("0x1.p0"), Some(1.0));
        assert_eq!(parse_golang_float("0xA.8p0"), Some(10.5));
        assert_eq!(parse_golang_float("0xffp0"), Some(255.0));
        assert_eq!(
            parse_golang_float("0x0p0").map(f64::to_bits),
            Some(0f64.to_bits())
        );
        assert_eq!(
            parse_golang_float("-0x0p0").map(f64::to_bits),
            Some((-0f64).to_bits())
        );

        assert_eq!(parse_golang_float("0x1.fffffffffffffp1023"), Some(f64::MAX));
        assert_eq!(
            parse_golang_float("0x1.fffffffffffff8p1023"),
            Some(f64::INFINITY)
        );
        assert_eq!(parse_golang_float("0x1p1024"), Some(f64::INFINITY));
        assert_eq!(parse_golang_float("0x1p-1022"), Some(f64::MIN_POSITIVE));
        assert_eq!(parse_golang_float("0x1p-1074"), Some(f64::from_bits(1)));
        assert_eq!(parse_golang_float("0x1.8p-1075"), Some(f64::from_bits(1)));
        assert_eq!(parse_golang_float("0x1p-1075"), Some(0.0));
        assert_eq!(
            parse_golang_float("0x0.fffffffffffffp-1022"),
            Some(f64::from_bits((1 << 52) - 1))
        );
        assert_eq!(parse_golang_float("0x1.00000000000008p0"), Some(1.0));
        assert_eq!(
            parse_golang_float("0x1.00000000000018p0"),
            Some(1.0 + 2.0 * f64::EPSILON)
        );
        assert_eq!(
            parse_golang_float("0x1.000000000000080000001p0"),
            Some(1.0 + f64::EPSILON)
        );
        assert_eq!(
            parse_golang_float("0x123456789abcdef0123p-8"),
            Some(0x123456789abcdef0123u128 as f64 / 256.0)
        );

        for invalid in [
            "0x",
            "0xp1",
            "0x1",
            "0x1.2.3p0",
            "0x1pz",
            "0xgp0",
            "0x1p",
            "0x-1p0",
            "1p0",
            "-NaN",
            "+nan",
        ] {
            assert_eq!(parse_golang_float(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn test_parse_special_values() {
        let scrape = r#"
# TYPE h histogram
h_bucket{le="1"} 1
h_bucket{le="0x1p1"} 1.5
h_bucket{le="+inf"} 2
hex 0x1.8p-1
lower_nan nan
upper_nan NAN
pos_inf +inf
neg_inf -Infinity
invalid wtf
"#;
        let br = io::BufReader::new(scrape.as_bytes());
        let s = Scrape::parse(br.lines()).unwrap();
        assert_eq!(s.samples.len(), 6);

        let mut values = HashMap::new();
        for sample in &s.samples {
            values.insert(sample.metric.as_str(), &sample.value);
        }

        for name in ["lower_nan", "upper_nan"] {
            let Value::Untyped(value) = values[name] else {
                panic!("expected untyped value for {name}, got {:?}", values[name]);
            };
            assert!(value.is_nan(), "{name}");
        }
        assert_eq!(values["pos_inf"], &Value::Untyped(f64::INFINITY));
        assert_eq!(values["neg_inf"], &Value::Untyped(f64::NEG_INFINITY));
        assert_eq!(values["hex"], &Value::Untyped(0.75));
        assert!(!values.contains_key("invalid"));
        assert_eq!(
            values["h"],
            &Value::Histogram(vec![
                HistogramCount {
                    less_than: 1f64,
                    count: 1f64,
                },
                HistogramCount {
                    less_than: 2f64,
                    count: 1.5f64,
                },
                HistogramCount {
                    less_than: f64::INFINITY,
                    count: 2f64,
                },
            ])
        );
    }

    #[test]
    fn test_parse_samples() {
        let scrape = r#"
# HELP http_requests_total The total number of HTTP requests.
# TYPE http_requests_total counter
http_requests_total{method="post",code="200"} 1027 1395066363000
http_requests_total{method="post",code="400"}    3 1395066363000

# Escaping in label values:
msdos_file_access_time_seconds{path="C:\\DIR\\FILE.TXT",error="Cannot find file:\n\"FILE.TXT\""} 1.458255915e9

# Minimalistic line:
metric_without_timestamp_and_labels 12.47

# A weird metric from before the epoch:
something_weird{problem="division by zero"} +Inf -3982045

# A histogram, which has a pretty complex representation in the text format:
# HELP http_request_duration_seconds A histogram of the request duration.
# TYPE http_request_duration_seconds histogram
http_request_duration_seconds_bucket{le="0.05"} 24054
http_request_duration_seconds_bucket{le="0.1"} 33444
http_request_duration_seconds_bucket{le="0.2"} 100392
http_request_duration_seconds_bucket{le="0.5"} 129389
http_request_duration_seconds_bucket{le="1"} 133988
http_request_duration_seconds_bucket{le="+Inf"} 144320
http_request_duration_seconds_sum 53423
http_request_duration_seconds_count 144320

# Finally a summary, which has a complex representation, too:
# HELP rpc_duration_seconds A summary of the RPC duration in seconds.
# TYPE rpc_duration_seconds summary
rpc_duration_seconds{quantile="0.01"} 3102
rpc_duration_seconds{quantile="0.05"} 3272
rpc_duration_seconds{quantile="0.5"} 4773
rpc_duration_seconds{quantile="0.9"} 9001
rpc_duration_seconds{quantile="0.99"} 76656
rpc_duration_seconds_sum 1.7560473e+07
rpc_duration_seconds_count 2693
"#;
        let br = io::BufReader::new(scrape.as_bytes());
        let s = Scrape::parse(br.lines()).unwrap();
        assert_eq!(s.samples.len(), 11);

        fn assert_match_sample<'a, F>(samples: &'a [Sample], f: F) -> &'a Sample
        where
            for<'r> F: FnMut(&'r &'a Sample) -> bool,
        {
            samples.iter().find(f).as_ref().unwrap()
        }
        assert_eq!(
            assert_match_sample(&s.samples, |s| s.metric == "http_requests_total"
                && s.labels.get("code") == Some("200")),
            &Sample {
                metric: "http_requests_total".to_string(),
                value: Value::Counter(1027f64),
                labels: Labels(
                    [("method", "post"), ("code", "200")]
                        .iter()
                        .map(pair_to_string)
                        .collect()
                ),
                timestamp: Timestamp::from_millisecond(1395066363000).unwrap(),
            }
        );
        assert_eq!(
            assert_match_sample(&s.samples, |s| s.metric == "http_requests_total"
                && s.labels.get("code") == Some("400")),
            &Sample {
                metric: "http_requests_total".to_string(),
                value: Value::Counter(3f64),
                labels: Labels(
                    [("method", "post"), ("code", "400")]
                        .iter()
                        .map(pair_to_string)
                        .collect()
                ),
                timestamp: Timestamp::from_millisecond(1395066363000).unwrap(),
            }
        );
        let msdos =
            assert_match_sample(&s.samples, |s| s.metric == "msdos_file_access_time_seconds");
        assert_eq!(msdos.labels.get("path"), Some(r"C:\DIR\FILE.TXT"));
        assert_eq!(
            msdos.labels.get("error"),
            Some("Cannot find file:\n\"FILE.TXT\"")
        );
    }

    #[test]
    fn test_parse_help_escapes() {
        let scrape = r#"
# HELP foo Path like C:\\DIR\nsecond line, with \"quotes\" and \t kept
foo 1
# HELP bar
bar 1
"#;
        let br = io::BufReader::new(scrape.as_bytes());
        let s = Scrape::parse(br.lines()).unwrap();
        assert_eq!(
            s.docs.get("foo").map(String::as_str),
            Some("Path like C:\\DIR\nsecond line, with \\\"quotes\\\" and \\t kept")
        );
        assert_eq!(s.docs.get("bar").map(String::as_str), Some(""));
    }

    #[test]
    fn test_parse_quoted_labels() {
        let scrape = r#"
# TYPE http_duration_seconds histogram
http_duration_seconds_bucket{route="/users/{id}",query="a=1,b=2",le="0.1"} 1
http_duration_seconds_bucket{route="/users/{id}",query="a=1,b=2",le="+Inf"} 2
http_duration_seconds_bucket{route="/users/{id}",query="a=1",le="0.1"} 3
http_duration_seconds_bucket{route="/users/{id}",query="a=1",le="+Inf"} 4
"#;
        let br = io::BufReader::new(scrape.as_bytes());
        let s = Scrape::parse(br.lines()).unwrap();
        assert_eq!(s.samples.len(), 2);

        let mut queries = Vec::new();
        for sample in &s.samples {
            assert_eq!(sample.labels.get("route"), Some("/users/{id}"));
            let Value::Histogram(buckets) = &sample.value else {
                panic!("expected histogram, got {:?}", sample.value);
            };
            assert_eq!(buckets.len(), 2);
            queries.push(sample.labels.get("query").unwrap());
        }
        queries.sort();
        assert_eq!(queries, ["a=1", "a=1,b=2"]);
    }

    #[test]
    fn test_parse_complex_formats_with_labels() {
        let scrape = r#"
# A histogram, which has a pretty complex representation in the text format:
# HELP http_request_duration_seconds A histogram of the request duration.
# TYPE http_request_duration_seconds histogram
http_request_duration_seconds_bucket{service="main",code="200",le="0.05"} 24054 1395066363000
http_request_duration_seconds_bucket{code="200",le="0.1",service="main"} 33444 1395066363000
http_request_duration_seconds_bucket{code="200",service="main",le="0.2"} 100392 1395066363000
http_request_duration_seconds_bucket{le="0.5",code="200",service="main"} 129389 1395066363000
http_request_duration_seconds_bucket{service="main",le="1",code="200"} 133988 1395066363000
http_request_duration_seconds_bucket{le="+Inf",service="main",code="200"} 144320 1395066363000
http_request_duration_seconds_sum{service="main",code="200"} 53423 1395066363000
http_request_duration_seconds_count{service="main",code="200"} 144320 1395066363000

# Finally a summary, which has a complex representation, too:
# HELP rpc_duration_seconds A summary of the RPC duration in seconds.
# TYPE rpc_duration_seconds summary
rpc_duration_seconds{service="backup",code="400",quantile="0.01"} 3102 1395066363000
rpc_duration_seconds{code="400",service="backup",quantile="0.05"} 3272 1395066363000
rpc_duration_seconds{code="400",quantile="0.5",service="backup"} 4773 1395066363000
rpc_duration_seconds{service="backup",quantile="0.9",code="400"} 9001 1395066363000
rpc_duration_seconds{quantile="0.99",service="backup",code="400"} 76656 1395066363000
rpc_duration_seconds_sum{service="backup",code="400"} 1.7560473e+07 1395066363000
rpc_duration_seconds_count{service="backup",code="400"} 2693 1395066363000
"#;
        let br = io::BufReader::new(scrape.as_bytes());
        let s = Scrape::parse(br.lines()).unwrap();
        assert_eq!(s.samples.len(), 6);

        fn assert_match_sample<'a, F>(samples: &'a [Sample], f: F) -> &'a Sample
        where
            for<'r> F: FnMut(&'r &'a Sample) -> bool,
        {
            samples.iter().find(f).as_ref().unwrap()
        }
        assert_eq!(
            assert_match_sample(&s.samples, |s| s.metric == "http_request_duration_seconds"
                && s.labels.get("service") == Some("main")),
            &Sample {
                metric: "http_request_duration_seconds".to_string(),
                value: Value::Histogram(vec![
                    HistogramCount {
                        less_than: 0.05f64,
                        count: 24054f64,
                    },
                    HistogramCount {
                        less_than: 0.1f64,
                        count: 33444f64,
                    },
                    HistogramCount {
                        less_than: 0.2f64,
                        count: 100392f64,
                    },
                    HistogramCount {
                        less_than: 0.5f64,
                        count: 129389f64,
                    },
                    HistogramCount {
                        less_than: 1.0f64,
                        count: 133988f64,
                    },
                    HistogramCount {
                        less_than: f64::INFINITY,
                        count: 144320f64,
                    },
                ]),
                labels: Labels(
                    [("service", "main"), ("code", "200")]
                        .iter()
                        .map(pair_to_string)
                        .collect()
                ),
                timestamp: Timestamp::from_millisecond(1395066363000).unwrap(),
            }
        );
        assert_eq!(
            assert_match_sample(&s.samples, |s| s.metric == "rpc_duration_seconds"
                && s.labels.get("service") == Some("backup")),
            &Sample {
                metric: "rpc_duration_seconds".to_string(),
                value: Value::Summary(vec![
                    SummaryCount {
                        quantile: 0.01f64,
                        count: 3102f64
                    },
                    SummaryCount {
                        quantile: 0.05f64,
                        count: 3272f64,
                    },
                    SummaryCount {
                        quantile: 0.5f64,
                        count: 4773f64,
                    },
                    SummaryCount {
                        quantile: 0.9f64,
                        count: 9001f64,
                    },
                    SummaryCount {
                        quantile: 0.99f64,
                        count: 76656f64
                    }
                ]),
                labels: Labels(
                    [("service", "backup"), ("code", "400")]
                        .iter()
                        .map(pair_to_string)
                        .collect()
                ),
                timestamp: Timestamp::from_millisecond(1395066363000).unwrap(),
            }
        );
    }
}
