//! Hadoop glob matching used by path and principal policies.

use regex::{Regex, RegexBuilder};

use crate::{HadoopError, Result};

/// A compiled glob pattern helper.
///
/// This mirrors the Java `GlobPattern` class converted to Rust. It
/// compiles a glob-like pattern into a `regex::Regex` and tracks whether
/// the pattern contained any wildcard constructs.
pub struct GlobPattern {
    compiled: Regex,
    has_wildcard: bool,
}

impl GlobPattern {
    /// Compile a glob pattern into a `GlobPattern`.
    pub fn new(glob: &str) -> Result<Self> {
        let mut regex = String::with_capacity(glob.len() * 2);
        let mut set_open: i32 = 0;
        let mut curly_open: i32 = 0;
        let mut has_wildcard = false;

        let mut chars = glob.chars().peekable();
        // track previous character for context (used for [! -> [^)
        let mut prev: Option<char> = None;
        let mut char_index: usize = 0; // character index for errors

        while let Some(c) = chars.next() {
            match c {
                '\\' => {
                    // escape: copy backslash and next char literally
                    let next = chars.next().ok_or_else(|| {
                        HadoopError::InvalidPath(format!(
                            "Missing escaped character at pos {}",
                            char_index + 1
                        ))
                    })?;
                    regex.push('\\');
                    regex.push(next);
                    char_index += 1; // we consumed one extra char
                    prev = Some(next);
                    char_index += 1;
                    continue;
                }
                '.' | '$' | '(' | ')' | '|' | '+' => {
                    // escape regex special chars that are not glob specials
                    regex.push('\\');
                }
                '*' => {
                    // glob * -> regex .*
                    regex.push_str(".*");
                    has_wildcard = true;
                    prev = Some('*');
                    char_index += 1;
                    continue;
                }
                '?' => {
                    // glob ? -> regex .
                    regex.push('.');
                    has_wildcard = true;
                    prev = Some('?');
                    char_index += 1;
                    continue;
                }
                '{' => {
                    // start non-capturing group
                    regex.push_str("(?:");
                    curly_open += 1;
                    has_wildcard = true;
                    prev = Some('{');
                    char_index += 1;
                    continue;
                }
                ',' => {
                    if curly_open > 0 {
                        regex.push('|');
                    } else {
                        regex.push(',');
                    }
                    prev = Some(',');
                    char_index += 1;
                    continue;
                }
                '}' => {
                    if curly_open > 0 {
                        curly_open -= 1;
                        regex.push(')');
                        prev = Some('}');
                        char_index += 1;
                        continue;
                    }
                }
                '[' => {
                    if set_open > 0 {
                        return Err(HadoopError::InvalidPath(format!(
                            "Unclosed character class at pos {}",
                            char_index
                        )));
                    }
                    set_open += 1;
                    has_wildcard = true;
                }
                '^' => {
                    if set_open == 0 {
                        regex.push('\\');
                    }
                }
                '!' => {
                    // [! -> [^ inside character class
                    if set_open > 0 && prev == Some('[') {
                        regex.push('^');
                    } else {
                        regex.push('!');
                    }
                    prev = Some('!');
                    char_index += 1;
                    continue;
                }
                ']' => {
                    // close set
                    set_open = 0;
                }
                _ => {}
            }

            regex.push(c);
            prev = Some(c);
            char_index += 1;
        }

        if set_open > 0 {
            return Err(HadoopError::InvalidPath(format!(
                "Unclosed character class at pos {}",
                glob.chars().count()
            )));
        }
        if curly_open > 0 {
            return Err(HadoopError::InvalidPath(format!(
                "Unclosed group at pos {}",
                glob.chars().count()
            )));
        }

        // Anchor the regex so it matches the entire input (Java Pattern.matches
        // requires a full match). Use DOTALL so '.' matches newline like
        // Java's Pattern.DOTALL.
        let anchored = format!("^{}$", regex);
        let re = RegexBuilder::new(&anchored)
            .dot_matches_new_line(true)
            .build()
            .map_err(|e| HadoopError::InvalidPath(format!("Regex compile error: {}", e)))?;

        Ok(GlobPattern {
            compiled: re,
            has_wildcard,
        })
    }

    /// Test whether an input matches the compiled glob.
    pub fn matches(&self, s: &str) -> bool {
        self.compiled.is_match(s)
    }

    /// Whether the glob contained wildcard constructs.
    pub fn has_wildcard(&self) -> bool {
        self.has_wildcard
    }
}
