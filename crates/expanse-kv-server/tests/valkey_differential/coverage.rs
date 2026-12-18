//! Coverage of the `docs/PRD.md` §4.2 command matrix by the case catalogue.
//!
//! The matrix is parsed from the PRD at test time, so a command or option
//! added to §4.2 without a case fails CI.

use crate::cases::{Case, Protos, Step};

/// One §4.2 command and the options listed for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Command {
    /// One or two upper-case words (`GET`, `MEMORY USAGE`).
    pub words: Vec<String>,
    pub options: Vec<String>,
}

/// The leading all-upper-case words of a backtick token: `MATCH prefix*`
/// gives `MATCH`, `MEMORY USAGE` both words, `SyncExpanseSet` none.
fn protocol_words(token: &str) -> Vec<String> {
    token
        .split_whitespace()
        .take_while(|w| !w.is_empty() && w.bytes().all(|b| b.is_ascii_uppercase()))
        .map(str::to_string)
        .collect()
}

/// Parses the `### 4.2` bullet list of `prd`. In each `- **Label:**`
/// bullet, a backtick token outside parentheses is a command and a token
/// inside parentheses is an option of the command before it.
pub fn parse_matrix(prd: &str) -> Result<Vec<Command>, String> {
    let mut lines = prd.lines().skip_while(|l| !l.starts_with("### 4.2"));
    if lines.next().is_none() {
        return Err("docs/PRD.md has no `### 4.2` heading".into());
    }
    let mut commands: Vec<Command> = Vec::new();
    for line in lines.take_while(|l| !l.starts_with('#')) {
        let Some(rest) = line.strip_prefix("- **") else {
            continue;
        };
        let Some((_, body)) = rest.split_once(":**") else {
            return Err(format!("§4.2 bullet without a `**Label:**`: {line}"));
        };
        let mut depth = 0usize;
        let mut chars = body.chars();
        while let Some(ch) = chars.next() {
            match ch {
                '(' => depth += 1,
                ')' => depth = depth.saturating_sub(1),
                '`' => {
                    let token: String = chars.by_ref().take_while(|c| *c != '`').collect();
                    let words = protocol_words(&token);
                    if words.is_empty() {
                        continue;
                    }
                    if depth == 0 {
                        commands.push(Command {
                            words,
                            options: Vec::new(),
                        });
                    } else {
                        let parent = commands
                            .last_mut()
                            .ok_or_else(|| format!("option `{token}` before any command"))?;
                        parent.options.push(words[0].clone());
                    }
                }
                _ => {}
            }
        }
    }
    Ok(commands)
}

/// Whether `step` sends `words` as its command (case-insensitive).
fn sends(step: &Step, words: &[String]) -> bool {
    let sent = step.words();
    sent.len() >= words.len()
        && sent
            .iter()
            .zip(words)
            .all(|(s, w)| s.eq_ignore_ascii_case(w.as_bytes()))
}

fn is_hello3(step: &Step) -> bool {
    let w = step.words();
    w.len() >= 2 && w[0].eq_ignore_ascii_case(b"HELLO") && w[1] == b"3"
}

/// Every §4.2 command or option no case exercises, as one line each. A
/// command must be sent under RESP2 and under RESP3 (a `Protos::Both` case,
/// or a step after `HELLO 3` in the same case); an option must appear in a
/// step that sends its command.
pub fn uncovered(matrix: &[Command], cases: &[Case]) -> Vec<String> {
    let mut missing = Vec::new();
    for cmd in matrix {
        let name = cmd.words.join(" ");
        let (mut resp2, mut resp3) = (false, false);
        for case in cases {
            let mut after_hello3 = false;
            for step in case.steps {
                if sends(step, &cmd.words) {
                    resp2 = true;
                    resp3 |= case.protos == Protos::Both || after_hello3;
                }
                after_hello3 |= is_hello3(step);
            }
        }
        if !resp2 {
            missing.push(format!("{name}: no case sends it"));
        } else if !resp3 {
            missing.push(format!("{name}: no case sends it under RESP3"));
        }
        for opt in &cmd.options {
            let used = cases.iter().flat_map(|c| c.steps).any(|s| {
                sends(s, &cmd.words)
                    && s.words()[cmd.words.len()..]
                        .iter()
                        .any(|a| a.eq_ignore_ascii_case(opt.as_bytes()))
            });
            if !used {
                missing.push(format!("{name} {opt}: no case uses the option"));
            }
        }
    }
    missing
}
