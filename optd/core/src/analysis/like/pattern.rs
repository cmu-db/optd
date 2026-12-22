//! Case-sensitive SQL LIKE over Unicode scalar values, not bytes or regex syntax.

#[derive(Debug, PartialEq)]
enum Token {
    Literal(char),
    One,
    Many,
}

#[derive(Debug, PartialEq)]
pub(super) struct Pattern(Vec<Token>);

impl Pattern {
    pub(super) fn parse(pattern: &str) -> Option<Self> {
        let mut chars = pattern.chars();
        let mut tokens = Vec::new();
        while let Some(c) = chars.next() {
            tokens.push(match c {
                '%' if tokens.last() == Some(&Token::Many) => continue,
                '%' => Token::Many,
                '_' => Token::One,
                // The IR has no ESCAPE field. Only interpret unambiguous default escapes.
                '\\' => match chars.next()? {
                    escaped @ ('%' | '_' | '\\') => Token::Literal(escaped),
                    _ => return None,
                },
                _ => Token::Literal(c),
            });
        }
        Some(Self(tokens))
    }

    pub(super) fn work_per_byte(&self) -> usize {
        self.0.len() + 1
    }

    pub(super) fn matches(&self, value: &str) -> bool {
        let mut rest = self.0.as_slice();
        let mut chars = value.chars();
        let mut retry = None;
        while let Some(c) = chars.clone().next() {
            match rest.split_first() {
                Some((Token::Many, suffix)) => {
                    // Try an empty match first. Only the last % needs a retry point.
                    retry = Some((suffix, chars.clone()));
                    rest = suffix;
                }
                Some((token, suffix)) if *token == Token::One || *token == Token::Literal(c) => {
                    chars.next();
                    rest = suffix;
                }
                _ => {
                    let Some((suffix, start)) = &mut retry else {
                        return false;
                    };
                    start.next();
                    chars = start.clone();
                    rest = suffix;
                }
            }
        }
        matches!(rest, [] | [Token::Many])
    }

    pub(super) fn universal(&self) -> bool {
        self.0 == [Token::Many]
    }

    pub(super) fn literal_count(&self) -> usize {
        self.0
            .iter()
            .filter(|t| matches!(t, Token::Literal(_)))
            .count()
    }

    pub(super) fn literal(&self) -> Option<String> {
        self.0
            .iter()
            .map(|token| match token {
                Token::Literal(c) => Some(*c),
                _ => None,
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcards_are_anchored_and_match_newlines_and_unicode() {
        for (pattern, value, expected) in [
            ("", "", true),
            ("", "a", false),
            ("%%", "", true),
            ("_", "é", true),
            ("_", "\n", true),
            ("_", "", false),
            ("ab%", "cab", false),
            ("%ab", "abc", false),
            ("%aa%a_b", "zaaaa\nb", true),
            ("%aa%a_b", "aab", false),
            (r"\%\_\\", r"%_\", true),
            (r"\%", "foo", false),
            ("a.*[b]", "a.*[b]", true),
            ("a.*[b]", "ab", false),
        ] {
            assert_eq!(
                Pattern::parse(pattern).unwrap().matches(value),
                expected,
                "{pattern:?} {value:?}"
            );
        }
        assert!(Pattern::parse("trailing\\").is_none());
        assert!(Pattern::parse(r"\x").is_none());
    }
}
