use jiff::Timestamp;

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write;
use std::io;
use std::ops::Deref;

#[derive(Debug, Eq, PartialEq)]
pub enum LineInfo<'a> {
    Doc {
        metric_name: &'a str,
        doc: &'a str,
    },
    Type {
        metric_name: String,
        metric_alias: Option<String>,
        sample_type: SampleType,
    },
    Sample {
        metric_name: &'a str,
        labels: Option<&'a str>,
        value: &'a str,
        timestamp: Option<&'a str>,
    },
    Empty,
    Ignored,
}

#[derive(Debug, Eq, PartialEq, Clone, Copy)]
pub enum SampleType {
    Counter,
    Gauge,
    Histogram,
    Summary,
    Untyped,
}

impl SampleType {
    pub fn parse(s: &str) -> SampleType {
        match s {
            "counter" => SampleType::Counter,
            "gauge" => SampleType::Gauge,
            "histogram" => SampleType::Histogram,
            "summary" => SampleType::Summary,
            _ => SampleType::Untyped,
        }
    }
}

impl<'a> LineInfo<'a> {
    pub fn parse(line: &'a str) -> LineInfo<'a> {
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

    fn parse_comment(mut tokens: Tokens<'a>) -> Option<LineInfo<'a>> {
        let (
            Some(Token::Whitespace),
            Some(Token::Word(keyword)),
            Some(Token::Whitespace),
            Some(Token::Word(metric_name)),
            Some(Token::Whitespace),
        ) = (
            tokens.next(),
            tokens.next(),
            tokens.next(),
            tokens.next(),
            tokens.next(),
        )
        else {
            return None;
        };

        match keyword {
            "HELP" => Some(LineInfo::Doc {
                metric_name,
                doc: tokens.0,
            }),
            "TYPE" => {
                let Some(Token::Word(sample_type)) = tokens.next() else {
                    return None;
                };

                let sample_type = SampleType::parse(sample_type);
                Some(LineInfo::Type {
                    metric_name: match sample_type {
                        SampleType::Histogram => format!("{}_bucket", metric_name),
                        _ => metric_name.to_string(),
                    },
                    metric_alias: match sample_type {
                        SampleType::Histogram => Some(metric_name.to_string()),
                        _ => None,
                    },
                    sample_type,
                })
            }
            _ => None,
        }
    }

    fn parse_sample(mut tokens: Tokens<'a>) -> Option<LineInfo<'a>> {
        let Some(Token::Word(metric_name)) = tokens.next() else {
            return None;
        };

        let (labels, next) = match tokens.next() {
            Some(Token::Labels("")) => return None,
            Some(Token::Labels(labels)) => (Some(labels), tokens.next()),
            next => (None, next),
        };

        let (Some(Token::Whitespace), Some(Token::Word(value) | Token::Text(value))) =
            (next, tokens.next())
        else {
            return None;
        };

        let timestamp = match (tokens.next(), tokens.next(), tokens.next()) {
            (None, _, _) => None,
            (
                Some(Token::Whitespace),
                Some(Token::Word(timestamp) | Token::Text(timestamp)),
                None | Some(Token::Whitespace),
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
    Text(&'a str),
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

fn parse_bucket(s: &str, label: &str) -> Option<(Labels, f64)> {
    let mut labels = Labels::parse(s);
    let value = labels.0.remove(label)?;
    let value = parse_golang_float(&value).ok()?;
    Some((labels, value))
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

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Labels(HashMap<String, String>);

impl Labels {
    fn new() -> Labels {
        Labels(HashMap::new())
    }

    fn parse(s: &str) -> Labels {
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

            let Some((name, value)) = pair.split_once('=') else {
                continue;
            };

            let name = name.trim();
            if name.is_empty() {
                continue;
            }

            let value = value.trim();
            labels.insert(
                name.to_string(),
                match value.strip_prefix('"').and_then(|v| v.strip_suffix('"')) {
                    Some(quoted) => unescape(quoted, Escaping::LabelValue),
                    None => value.to_string(),
                },
            );
        }

        Labels(labels)
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(|x| x.as_str())
    }
}

fn unescape(s: &str, escaping: Escaping) -> String {
    let mut unescaped = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            unescaped.push(c);
            continue;
        }

        match chars.next() {
            Some('n') => unescaped.push('\n'),
            Some('\\') => unescaped.push('\\'),
            Some('"') if matches!(escaping, Escaping::LabelValue) => unescaped.push('"'),
            Some(c) => {
                unescaped.push('\\');
                unescaped.push(c);
            }
            None => unescaped.push('\\'),
        }
    }

    unescaped
}

enum Escaping {
    LabelValue,
    Help,
}

impl Deref for Labels {
    type Target = HashMap<String, String>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl core::fmt::Display for Labels {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> Result<(), core::fmt::Error> {
        let sorted = self.iter().collect::<BTreeMap<_, _>>();
        for (i, (k, v)) in sorted.into_iter().enumerate() {
            if i > 0 {
                f.write_str(",")?;
            }
            write!(f, r#"{k}=""#)?;
            for c in v.chars() {
                match c {
                    '\\' => f.write_str(r"\\")?,
                    '"' => f.write_str(r#"\""#)?,
                    '\n' => f.write_str(r"\n")?,
                    c => f.write_char(c)?,
                }
            }
            f.write_char('"')?;
        }
        Ok(())
    }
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
        if let &mut Value::Histogram(ref mut hs) = self {
            hs.push(h)
        }
    }

    fn push_summary(&mut self, s: SummaryCount) {
        if let &mut Value::Summary(ref mut ss) = self {
            ss.push(s)
        }
    }
}

#[derive(Clone, Debug)]
pub struct Scrape {
    pub docs: HashMap<String, String>,
    pub samples: Vec<Sample>,
}

fn parse_golang_float(s: &str) -> Result<f64, <f64 as std::str::FromStr>::Err> {
    match s.to_lowercase().as_str() {
        "nan" => Ok(f64::NAN), // f64::parse doesn't recognize 'nan'
        s => s.parse::<f64>(), // f64::parse expects lowercase [+-]inf
    }
}

impl Scrape {
    pub fn parse(lines: impl Iterator<Item = io::Result<String>>) -> io::Result<Scrape> {
        Scrape::parse_at(lines, Timestamp::now())
    }

    pub fn parse_at(
        lines: impl Iterator<Item = io::Result<String>>,
        sample_time: Timestamp,
    ) -> io::Result<Scrape> {
        let mut docs: HashMap<String, String> = HashMap::new();
        let mut types: HashMap<String, SampleType> = HashMap::new();
        let mut aliases: HashMap<String, String> = HashMap::new();
        let mut buckets: HashMap<(String, String), Sample> = HashMap::new();
        let mut samples: Vec<Sample> = vec![];

        for read_line in lines {
            let line = read_line?;
            match LineInfo::parse(&line) {
                LineInfo::Doc { metric_name, doc } => {
                    docs.insert(metric_name.to_string(), unescape(doc, Escaping::Help));
                }
                LineInfo::Type {
                    ref metric_name,
                    ref metric_alias,
                    ref sample_type,
                } => {
                    types.insert(metric_name.to_string(), *sample_type);
                    if let Some(alias) = metric_alias.as_ref() {
                        aliases.insert(metric_name.to_string(), alias.to_string());
                    }
                }
                LineInfo::Sample {
                    metric_name,
                    ref labels,
                    value,
                    timestamp,
                } => {
                    // Parse value or skip
                    let fvalue = if let Ok(v) = parse_golang_float(value) {
                        v
                    } else {
                        continue;
                    };
                    // Parse timestamp or use given sample time
                    let timestamp = if let Some(time) = timestamp
                        .and_then(|x| x.parse::<i64>().ok())
                        .and_then(|ts_millis| Timestamp::from_millisecond(ts_millis).ok())
                    {
                        time
                    } else {
                        sample_time
                    };
                    match (types.get(metric_name), labels) {
                        (Some(SampleType::Histogram), Some(labels)) => {
                            if let Some((labels, lt)) = parse_bucket(labels, "le") {
                                let sample = buckets
                                    .entry((metric_name.to_string(), labels.to_string()))
                                    .or_insert(Sample {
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
                                    .or_insert(Sample {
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
                            labels: labels.map_or(Labels::new(), Labels::parse),
                            value: match ty {
                                Some(SampleType::Counter) => Value::Counter(fvalue),
                                Some(SampleType::Gauge) => Value::Gauge(fvalue),
                                _ => Value::Untyped(fvalue),
                            },
                            timestamp,
                        }),
                    };
                }
                _ => {}
            }
        }
        samples.extend(buckets.drain().map(|(_k, v)| v).collect::<Vec<_>>());
        Ok(Scrape { docs, samples })
    }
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
                metric_name: "foo",
                value: "2",
                labels: None,
                timestamp: None,
            }
        );
        assert_eq!(
            LineInfo::parse("foo wtf -1"),
            LineInfo::Sample {
                metric_name: "foo",
                value: "wtf",
                labels: None,
                timestamp: Some("-1"),
            }
        );
        assert_eq!(LineInfo::parse("foo=2"), LineInfo::Ignored,);
        assert_eq!(LineInfo::parse("foo"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("foo{} 2"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("foo{bar=baz}2"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("foo{bar=baz 2"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("foo 2{bar}"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("foo 2 1543182234{"), LineInfo::Ignored);
        assert_eq!(
            LineInfo::parse("foo{bar=\"baz quux\"} 2"),
            LineInfo::Sample {
                metric_name: "foo",
                value: "2",
                labels: Some("bar=\"baz quux\""),
                timestamp: None,
            }
        );
        assert_eq!(
            LineInfo::parse(r#"foo{route="/users/{id}",q="}\"}"} 2"#),
            LineInfo::Sample {
                metric_name: "foo",
                value: "2",
                labels: Some(r#"route="/users/{id}",q="}\"}""#),
                timestamp: None,
            }
        );
        assert_eq!(
            LineInfo::parse("foo{bar=baz}\t2  1543182234 trailing"),
            LineInfo::Sample {
                metric_name: "foo",
                value: "2",
                labels: Some("bar=baz"),
                timestamp: Some("1543182234"),
            }
        );
        assert_eq!(
            LineInfo::parse("foo 2 1543182234"),
            LineInfo::Sample {
                metric_name: "foo",
                value: "2",
                labels: None,
                timestamp: Some("1543182234"),
            }
        );
        assert_eq!(
            LineInfo::parse("foo{bar=baz} 2 1543182234"),
            LineInfo::Sample {
                metric_name: "foo",
                value: "2",
                labels: Some("bar=baz"),
                timestamp: Some("1543182234"),
            }
        );
        assert_eq!(
            LineInfo::parse("foo{bar=baz,quux=nonce} 2 1543182234"),
            LineInfo::Sample {
                metric_name: "foo",
                value: "2",
                labels: Some("bar=baz,quux=nonce"),
                timestamp: Some("1543182234"),
            }
        );
        assert_eq!(
            LineInfo::parse("# HELP foo this is a docstring"),
            LineInfo::Doc {
                metric_name: "foo",
                doc: "this is a docstring"
            },
        );
        assert_eq!(
            LineInfo::parse("#\tHELP  foo \t this is a docstring"),
            LineInfo::Doc {
                metric_name: "foo",
                doc: "this is a docstring"
            },
        );
        assert_eq!(LineInfo::parse("# HELP foo"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("#HELP foo doc"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("# HELPER foo doc"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("# HELP foo{} doc"), LineInfo::Ignored);
        assert_eq!(
            LineInfo::parse("# TYPE foobar bazquux"),
            LineInfo::Type {
                metric_name: "foobar".to_string(),
                metric_alias: None,
                sample_type: SampleType::Untyped,
            },
        );
        assert_eq!(
            LineInfo::parse("#\tTYPE  foo \t histogram"),
            LineInfo::Type {
                metric_name: "foo_bucket".to_string(),
                metric_alias: Some("foo".to_string()),
                sample_type: SampleType::Histogram,
            },
        );
        assert_eq!(
            LineInfo::parse("# TYPE foo counter trailing"),
            LineInfo::Type {
                metric_name: "foo".to_string(),
                metric_alias: None,
                sample_type: SampleType::Counter,
            },
        );
        assert_eq!(LineInfo::parse("# TYPE foo counter-ish"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("# TYPE foo"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("# TYPE foo -counter"), LineInfo::Ignored);
        assert_eq!(LineInfo::parse("# a comment"), LineInfo::Ignored);
        assert_eq!(
            LineInfo::parse("job:http_requests:rate5m{job=\"api\"} 2.5"),
            LineInfo::Sample {
                metric_name: "job:http_requests:rate5m",
                value: "2.5",
                labels: Some("job=\"api\""),
                timestamp: None,
            }
        );
        assert_eq!(
            LineInfo::parse("# HELP job:http_requests:rate5m Request rate"),
            LineInfo::Doc {
                metric_name: "job:http_requests:rate5m",
                doc: "Request rate",
            }
        );
        assert_eq!(
            LineInfo::parse("# TYPE job:http_requests:rate5m gauge"),
            LineInfo::Type {
                metric_name: "job:http_requests:rate5m".to_string(),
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
            Labels::parse("foo=bar"),
            Labels([("foo", "bar")].iter().map(pair_to_string).collect())
        );
        assert_eq!(
            Labels::parse("foo=bar,"),
            Labels([("foo", "bar")].iter().map(pair_to_string).collect())
        );
        assert_eq!(
            Labels::parse(",foo=bar,"),
            Labels([("foo", "bar")].iter().map(pair_to_string).collect())
        );
        assert_eq!(
            Labels::parse("=,foo=bar,"),
            Labels([("foo", "bar")].iter().map(pair_to_string).collect())
        );
        assert_eq!(
            Labels::parse(r#"foo="bar""#),
            Labels([("foo", "bar")].iter().map(pair_to_string).collect())
        );
        assert_eq!(
            Labels::parse(r#"foo="bar",baz="quux""#),
            Labels(
                [("foo", "bar"), ("baz", "quux")]
                    .iter()
                    .map(pair_to_string)
                    .collect()
            )
        );
        assert_eq!(
            Labels::parse(r#"foo="foo bar",baz="baz quux""#),
            Labels(
                [("foo", "foo bar"), ("baz", "baz quux")]
                    .iter()
                    .map(pair_to_string)
                    .collect()
            )
        );
        assert_eq!(Labels::parse("==="), Labels(HashMap::new()),);
        assert_eq!(
            Labels::parse(r#"a="x,y=z}" , b = "q\"\\\n\t""#),
            Labels(
                [("a", "x,y=z}"), ("b", "q\"\\\n\\t")]
                    .iter()
                    .map(pair_to_string)
                    .collect()
            )
        );

        let labels = Labels::parse(r#"a="x\",b=\"y",b="\\\n""#);
        assert_eq!(labels.get("a"), Some(r#"x",b="y"#));
        assert_eq!(labels.to_string(), r#"a="x\",b=\"y",b="\\\n""#);
        assert_eq!(Labels::parse(&labels.to_string()), labels);
    }

    #[test]
    fn test_golang_float() {
        assert_eq!(parse_golang_float("1.0"), Ok(1.0f64));
        assert_eq!(parse_golang_float("-1.0"), Ok(-1.0f64));
        assert!(parse_golang_float("NaN").unwrap().is_nan());
        assert_eq!(parse_golang_float("Inf"), Ok(f64::INFINITY));
        assert_eq!(parse_golang_float("+Inf"), Ok(f64::INFINITY));
        assert_eq!(parse_golang_float("-Inf"), Ok(f64::NEG_INFINITY));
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
"#;
        let br = io::BufReader::new(scrape.as_bytes());
        let s = Scrape::parse(br.lines()).unwrap();
        assert_eq!(
            s.docs.get("foo").map(String::as_str),
            Some("Path like C:\\DIR\nsecond line, with \\\"quotes\\\" and \\t kept")
        );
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
