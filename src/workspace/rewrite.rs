/// Replaces one path with another in a byte stream, also when it is split between chunks.
///
/// A Windows path is found whatever its slashes and letter case, and also with the doubled backslashes of
/// JSON. The replacement copies the slashes it finds, so a Unix path becomes `C:/dir`, which is valid on
/// Windows and inside JSON. When a Windows path becomes a Unix one, the rest of that path gets forward
/// slashes too.
pub struct Rewriter {
    from: Vec<u8>,
    to: String,
    from_windows: bool,
    to_windows: bool,
    /// Input that could be the start of a match.
    held: Vec<u8>,
    /// Inside the rest of a Windows path that became a Unix one.
    tail: Option<Slash>,
}

#[derive(Clone, Copy, PartialEq)]
enum Slash {
    Forward,
    Back,
    Double,
}

enum Match {
    No,
    /// The input ended first.
    Maybe,
    Yes(usize, Slash),
}

impl Rewriter {
    pub fn new(from: &str, to: &str) -> Rewriter {
        let trim = |s: &str| s.trim_end_matches(['/', '\\']).to_owned();
        Rewriter {
            from: trim(from).into_bytes(),
            to: trim(to),
            from_windows: is_windows(from),
            to_windows: is_windows(to),
            held: Vec::new(),
            tail: None,
        }
    }

    /// Returns what is ready to pass on. Holds back only what could be the start of a match.
    pub fn push(&mut self, chunk: &[u8]) -> Vec<u8> {
        self.scan(chunk, false)
    }

    pub fn finish(mut self) -> Vec<u8> {
        self.scan(&[], true)
    }

    fn scan(&mut self, chunk: &[u8], last: bool) -> Vec<u8> {
        let mut input = std::mem::take(&mut self.held);
        input.extend_from_slice(chunk);
        let mut out = Vec::with_capacity(input.len());
        let mut rest = &input[..];
        while let Some((&b, after)) = rest.split_first() {
            match self.find(rest, last) {
                Match::Yes(len, slash) => {
                    out.extend(self.replacement(slash));
                    self.tail = (self.from_windows && !self.to_windows).then_some(slash);
                    rest = &rest[len..];
                    continue;
                }
                Match::Maybe => break,
                Match::No => {}
            }
            match (self.tail, b, after.first()) {
                (Some(Slash::Back), b'\\', _) => out.push(b'/'),
                (Some(Slash::Double), b'\\', Some(b'\\')) => {
                    out.push(b'/');
                    rest = &after[1..];
                    continue;
                }
                (Some(Slash::Double), b'\\', None) if !last => break,
                _ => {
                    if b == b'\\' || b.is_ascii_whitespace() || b"\"'<>|*?:,;()".contains(&b) {
                        self.tail = None;
                    }
                    out.push(b);
                }
            }
            rest = after;
        }
        self.held = rest.to_vec();
        out
    }

    /// Whether `input` starts with the path. `/a/bc` does not start with `/a/b`.
    fn find(&self, input: &[u8], last: bool) -> Match {
        let mut slash = None;
        let mut at = 0;
        if self.from.is_empty() {
            return Match::No;
        }
        for &want in &self.from {
            let Some(&b) = input.get(at) else {
                return if last { Match::No } else { Match::Maybe };
            };
            at += 1;
            if !self.from_windows {
                if b != want {
                    return Match::No;
                }
            } else if want == b'/' || want == b'\\' {
                let found = match (b, input.get(at)) {
                    (b'/', _) => Slash::Forward,
                    (b'\\', Some(b'\\')) => {
                        at += 1;
                        Slash::Double
                    }
                    (b'\\', _) => Slash::Back,
                    _ => return Match::No,
                };
                slash.get_or_insert(found);
            } else if !b.eq_ignore_ascii_case(&want) {
                return Match::No;
            }
        }
        match input.get(at) {
            Some(b) if b.is_ascii_alphanumeric() || b"_-".contains(b) || *b >= 0x80 => Match::No,
            None if !last => Match::Maybe,
            _ => Match::Yes(at, slash.unwrap_or(Slash::Forward)),
        }
    }

    fn replacement(&self, slash: Slash) -> Vec<u8> {
        if !self.to_windows {
            return self.to.clone().into_bytes();
        }
        let sep = match slash {
            Slash::Forward => "/",
            Slash::Back => "\\",
            Slash::Double => "\\\\",
        };
        self.to.replace(['/', '\\'], sep).into_bytes()
    }
}

fn is_windows(path: &str) -> bool {
    path.starts_with("\\\\") || path.as_bytes().get(1) == Some(&b':')
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whole, byte by byte, and cut in two at every place: the result must not depend on the chunks.
    fn rewrite(from: &str, to: &str, input: &str) -> String {
        let run = |chunks: &[&[u8]]| {
            let mut r = Rewriter::new(from, to);
            let mut out: Vec<u8> = chunks.iter().flat_map(|c| r.push(c)).collect();
            out.extend(r.finish());
            String::from_utf8(out).unwrap()
        };
        let input = input.as_bytes();
        let whole = run(&[input]);
        assert_eq!(run(&input.chunks(1).collect::<Vec<_>>()), whole);
        for i in 0..input.len() {
            assert_eq!(run(&[&input[..i], &input[i..]]), whole, "cut at {i}");
        }
        whole
    }

    #[test]
    fn unix_paths() {
        let r = |s| rewrite("/cache/1/tree", "/home/me/repo", s);
        assert_eq!(
            r("at /cache/1/tree/a.ts:3 (/cache/1/tree)\n"),
            "at /home/me/repo/a.ts:3 (/home/me/repo)\n"
        );
        assert_eq!(r("file:///cache/1/tree"), "file:///home/me/repo");
        assert_eq!(
            r("/cache/1/cache/1/tree/x"),
            "/cache/1/home/me/repo/x",
            "a match inside a failed one"
        );
        assert_eq!(
            r("/cache/1/tree2 /cache/1/tree-x"),
            "/cache/1/tree2 /cache/1/tree-x"
        );
        assert_eq!(r("/cache/1/tre"), "/cache/1/tre");
    }

    #[test]
    fn windows_and_unix() {
        let to_windows = |s| rewrite("/w/tree", r"C:\Users\me\repo", s);
        assert_eq!(
            to_windows(r#"{"f":"/w/tree/a.ts"}"#),
            r#"{"f":"C:/Users/me/repo/a.ts"}"#
        );

        let to_unix = |s| rewrite(r"C:\w\tree", "/home/me/repo", s);
        for (input, want) in [
            (r"C:\w\tree\src\a.rs:1:2", "/home/me/repo/src/a.rs:1:2"),
            (r"c:/w/Tree/src/a.rs", "/home/me/repo/src/a.rs"),
            (
                r#"{"f":"C:\\w\\tree\\src\\a.rs","t":"x\ny"}"#,
                r#"{"f":"/home/me/repo/src/a.rs","t":"x\ny"}"#,
            ),
            (
                r#""in C:\\w\\tree\\a.rs\nnext\\line""#,
                r#""in /home/me/repo/a.rs\nnext\\line""#,
            ),
            (r"D:\w\tree\a \d", r"D:\w\tree\a \d"),
        ] {
            assert_eq!(to_unix(input), want);
        }

        let both = |s| rewrite(r"C:\w\tree", r"D:\me\repo", s);
        assert_eq!(
            both(r"C:\w\tree\a C:/w/tree/a C:\\w\\tree\\a"),
            r"D:\me\repo\a D:/me/repo/a D:\\me\\repo\\a"
        );
    }

    #[test]
    fn holds_back_only_a_possible_match() {
        let mut r = Rewriter::new("/w/tree", "/r");
        assert_eq!(r.push(b"50% done"), b"50% done");
        assert_eq!(r.push(b"\rpassword: "), b"\rpassword: ");
        assert_eq!(r.push(b"see /w/t"), b"see ");
        assert_eq!(r.push(b"ea "), b"/w/tea ");
        assert_eq!(r.push(b"/w/tree"), b"");
        assert_eq!(r.push(b"\n"), b"/r\n");
        assert_eq!(r.push(b"/w"), b"");
        assert_eq!(r.finish(), b"/w");
    }
}
