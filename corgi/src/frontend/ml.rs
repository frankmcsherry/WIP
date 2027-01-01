//! A small ML-flavoured expression surface, concatenative-by-juxtaposition: a value is followed by
//! its operator stages with no separator (`input iota fold_add`). `let` boils binding into shared
//! edges (no re-derivation), with product destructuring; lambdas (`x -> …`) are the map/match bodies;
//! sums are built/eliminated via `inject`/`match`. A stage-chain runs until a token that can't begin a
//! stage — notably the `let` body's `in`, the one identifier allowed to follow a complete chain.
//!
//! This surface is a notation for the core graph, not a language over it. A construct belongs here
//! when it lowers to core nodes fixed by its syntax alone, adds no work the text doesn't show, and
//! is not a second way to write something already writable. Anything that decides which op to use
//! from shapes or kinds, or inserts ops the text doesn't name, belongs to a language that lowers
//! to this one.
//!
//!   expr   = 'let' pat '=' expr 'in' expr
//!          | 'enum' IDENT '=' IDENT shape? ('|' IDENT shape?)* 'in' expr  -- a compile-time table; names ERASE here
//!          | 'type' IDENT '=' shape 'in' expr                       -- an alias, erased
//!          | 'struct' IDENT '=' '{' IDENT ':' shape (',' IDENT ':' shape)* '}' 'in' expr  -- a tuple with named fields, erased
//!          | pipe
//!   shape  = 'int' | 'float' | '()' | '(' shape (',' shape)* ')' | 'List' '(' shape ')' | ENUM
//!          | '_'                                       -- a hole: any shape (not in a declaration)
//!   pat    = (IDENT | '_' | '(' (pat (',' pat)*)? ')' | STRUCT '{' field (',' field)* (',' '..')? '}') (':' shape)?
//!   field  = IDENT ('=' pat)?                          -- `f` is short for `f = f`; `..` stands for the fields not named
//!   pipe   = atom apply*                               -- juxtaposition; chain ends before `in`
//!   apply  = 'map' '(' lambda ')'
//!          | ('fold' | 'scan') '(' lambda ')'                 -- (seed, list); lambda is (acc, x)
//!          | 'map_variant' tag '(' lambda ')'
//!          | 'match' '(' (tag '(' lambda ')')(',' …)* ')'   -- MapSum + Unwrap
//!          | 'inject' VARIANT                               -- sum construction (its other lanes shaped)
//!          | 'branch' (NUM | ENUM)                          -- lane count, literal or by enum name
//!          | 'split' STR                                    -- delimiter as a one-byte string
//!          | 'call' IDENT                                   -- a word the host bound in the `Scope`
//!          | '.' NUM                                        -- projection
//!          | '.' IDENT                                      -- a field of a value known to be a struct
//!          | ':' shape                                      -- ascription: the value has this shape
//!          | IDENT NUM?
//!   tag    = NUM | VARIANT                              -- a variant name resolves to its tag
//!   VARIANT = IDENT | ENUM '::' IDENT                   -- `Foo::Bar` where two enums declare a `Bar`
//!   lambda = pat '->' expr                              -- a tuple pattern destructures the parameter
//!   atom   = '(' (expr (',' expr)*)? ')' | IDENT | LIT | STR   -- 'input' is the root; '(' … ')' is a tuple
//!          | '[' (expr (',' expr)*)? ']'                -- one list, a literal if all elements are constants
//!          | STRUCT '{' IDENT ('=' expr)? (',' IDENT ('=' expr)?)* '}'  -- every field once, in any order
//!   const  = (NUM | LIT | STR | '(' (const (',' const)*)? ')' | '[' (const (',' const)*)? ']') (':' shape)?
//!   LIT    = '-'? DIGITS                                        -- an Int
//!          | '-'? DIGITS ('.' DIGITS)? (('e'|'E') [+-]? DIGITS)?  -- a Float, with a fraction or exponent
//!   IDENT  = (XID_Start | '_') XID_Continue*, but not '_' alone  -- in NFC, no invisible characters (`ident`)
//!
//! Parentheses build a tuple wherever they appear: `(e)` in an expression is a one-field tuple, as
//! `(x)` is in a pattern and `(int)` in a shape, and `()` is the tuple with no fields, the unit, in
//! all three (in a pattern it binds nothing). Nothing needs parentheses for grouping, as stages
//! apply by juxtaposition.
//!
//! A literal is a column of one constant, as long as the input of the scope it appears in (a
//! lambda's parameter, or `input`). Bodies are closed, so that is the length of every value in
//! the scope. A NUM after an op that takes one is its parameter (`chunk 3`, `branch 2`); anywhere
//! else it is an Int, as `-3` is. `#` starts a comment to the end of the line. (What runs is not
//! always what is written here: `Program` turns a binary op on a pair holding a literal,
//! `(x, 1) sub`, into one op that carries the constant, so no column of the constant is built; see
//! `corgi::immediates`.)
//!
//! An Int literal is an integer and a Float literal an `f64`; arithmetic takes its kind from its
//! operands, so `(1.5, 2.5) add` is a float add and `(1, 2.5) add` a shape error.
//!
//! A list literal is a constant too, one list filled like any literal, as a string is: `"ab"` is
//! `[97, 98]`, the same node holding the same value. Its elements are constants of one shape:
//! numbers, strings, `()`, and tuples and lists of these (`[(0, "GET"), (1, "PUT")]`). An empty
//! list takes its shape from the elements beside it (`[[1], []]`) or from an ascription
//! (`[] : List(int)`).
//! Brackets can also hold expressions.
//! `[x]` means `x enlist`, and `[a, b, (a, b) add]` appends the three enlisted columns in one pass.
//! In a computed list, ascribe empty elements explicitly, as in `[[x], [] : List(int)]`.
//!
//! An ascription `: S` says a value has the shape `S`, as a stage (`xs : List(int)`) or on a
//! pattern (`(acc : (int, int), x : int) -> …`), `_` being a hole and an enum naming its sum (a
//! variant declared without a payload is a hole). It is a check, made when the program is typed:
//! one `Op::Pattern`, which a tuple pattern's own nesting joins. It converts nothing and steers
//! nothing; the one place it gives a shape instead of checking one is the empty list, which has
//! none of its own.
//!
//! A struct is a tuple whose fields have names, as an enum is a sum whose lanes have names, and
//! its names erase at parse in the same way. `Name` in a shape is the tuple of its fields' shapes,
//! in declared order, which is also the order rows sort in. A field name means something only
//! through a struct the text names: `.f` reads field `f` of a value known to be one, that is a
//! name bound by an ascribed pattern (`m : Message -> m.creator`, `let m : Message = …`), an
//! ascription stage (`x : Message .creator`), a field declared as a struct (`m.author.name`), or a
//! name bound by a struct pattern. Field names belong to their struct, so two structs may each
//! have an `id`. `Name { f = e, … }` builds the tuple and checks it is the struct (the check an
//! ascription makes, which `compile` removes), and `Name { f, g = p, .. }` takes one apart. So a
//! program with names is the graph its positional version is.
//!
//! A program is parsed in a `Scope` (`parse_ml_in`; `parse_ml` is the empty one): names the host
//! binds, as it binds `input`. `x call name` grafts the graph the host bound to `name` with `x` as
//! its input — a host kernel is a graph of one node, and a word may also be written in corgi — and
//! the scope's enums are declared in every program parsed in it. Only `call` reaches the host's
//! words, so they and corgi's own never collide.
//!
//! e.g.  let (subj, vals) = input.1 transpose in vals fold_add
//!       e match (0 (lo -> lo), 1 (hi -> (hi, 100) add))   -- exhaustive ⇒ Unwrap types it
//!       enum Size = Lo | Hi in … match (Lo (l -> l), Hi (h -> (h, 100) add))
//!       enum Opt = None () | Some int in xs inject Some  -- tag xs into Some; None is an empty unit lane
//!       enum Option = None () | Some in (3 inject Some, "dog" inject Some)  -- Some takes its payload's shape
//!       type Text = List(int) in let x : Text = input in x  -- an erased shape alias
//!       struct Hand = { id: int, bid: int } in input map (h : Hand -> h.bid)  -- `.1`, by name

use super::{name::{continues, ident, whole}, resolve, retired, takes_num};
use crate::graph::{Builder, Graph, Node, NodeKind};
use crate::ops::{CmpOp, NumOp, Op, Pattern, Pred};
use crate::shape::Shape;
use crate::{Heap, Handle, Scalar, rest::{Root, publish}};
use std::collections::HashMap;

// ----- tokens ------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    Arrow, // ->
    Dot,
    LParen,
    RParen,
    Comma,
    Eq,
    Bar, // | — the variant separator in an `enum` declaration
    PathSep, // :: — between an enum and its variant, `Foo::Bar`
    Colon, // : — before a shape, in an ascription
    LBracket, // [
    ComputedList, // a [ already found to contain an expression while parsing an enclosing list
    RBracket, // ]
    LBrace, // { — a struct's fields
    RBrace, // }
    Ident(String), // in NFC
    Wild, // _
    Num(u64),   // a non-negative integer: an op's parameter (`chunk 3`, `branch 2`), or an Int
    Lit(Scalar), // a constant no parameter can be: a negative Int (`-3`) or a Float (`0.7`)
    Str(Vec<u8>),
}

/// `line:column` of char offset `at` in `cs`, both 1-based, for error messages.
fn position(cs: &[char], at: usize) -> String {
    let before = &cs[..at.min(cs.len())];
    let line = before.iter().filter(|&&c| c == '\n').count() + 1;
    let col = before.iter().rev().take_while(|&&c| c != '\n').count() + 1;
    format!("{line}:{col}")
}

/// the tokens of `s`, and the char offset where each begins. `#` starts a comment to end of line.
fn lex(s: &str) -> Result<(Vec<Tok>, Vec<usize>), String> {
    let cs: Vec<char> = s.chars().collect();
    let mut toks = Vec::new();
    let mut starts = Vec::new();
    let mut i = 0;
    let (mut upto, mut byte) = (0, 0); // `cs[upto]` begins at `s[byte..]`, brought forward at each name
    while i < cs.len() {
        let c = cs[i];
        let start = i;
        let tok = match c {
            c if c.is_whitespace() => {
                i += 1;
                continue;
            }
            '#' => {
                while i < cs.len() && cs[i] != '\n' {
                    i += 1;
                }
                continue;
            }
            '-' if cs.get(i + 1) == Some(&'>') => {
                i += 2;
                Tok::Arrow
            }
            '.' => {
                i += 1;
                Tok::Dot
            }
            '(' => {
                i += 1;
                Tok::LParen
            }
            ')' => {
                i += 1;
                Tok::RParen
            }
            ',' => {
                i += 1;
                Tok::Comma
            }
            '=' => {
                i += 1;
                Tok::Eq
            }
            '|' => {
                i += 1;
                Tok::Bar
            }
            ':' if cs.get(i + 1) == Some(&':') => {
                i += 2;
                Tok::PathSep
            }
            ':' => {
                i += 1;
                Tok::Colon
            }
            '[' => {
                i += 1;
                Tok::LBracket
            }
            ']' => {
                i += 1;
                Tok::RBracket
            }
            '{' => {
                i += 1;
                Tok::LBrace
            }
            '}' => {
                i += 1;
                Tok::RBrace
            }
            '"' => {
                i += 1; // opening quote
                let mut bytes = Vec::new();
                loop {
                    match cs.get(i) {
                        Some('"') => {
                            i += 1;
                            break;
                        }
                        Some(&ch) => {
                            bytes.extend_from_slice(ch.encode_utf8(&mut [0; 4]).as_bytes());
                            i += 1;
                        }
                        None => return Err(format!("{}: unterminated string literal", position(&cs, start))),
                    }
                }
                Tok::Str(bytes)
            }
            c if c.is_ascii_digit() || (c == '-' && cs.get(i + 1).is_some_and(|d| d.is_ascii_digit())) => {
                let digit = |j: usize| cs.get(j).is_some_and(|d| d.is_ascii_digit());
                let mut text = String::from(c);
                i += 1;
                while digit(i) {
                    text.push(cs[i]);
                    i += 1;
                }
                // A fraction or exponent makes a float, but not right after a `.`: there a number
                // is a projection, and `x.0.1` is two of them.
                let projecting = toks.last() == Some(&Tok::Dot);
                let mut float = false;
                if !projecting && cs.get(i) == Some(&'.') && digit(i + 1) {
                    float = true;
                    text.push('.');
                    i += 1;
                    while digit(i) {
                        text.push(cs[i]);
                        i += 1;
                    }
                }
                if !projecting
                    && matches!(cs.get(i), Some('e') | Some('E'))
                    && (digit(i + 1) || (matches!(cs.get(i + 1), Some('+') | Some('-')) && digit(i + 2)))
                {
                    float = true;
                    text.push('e');
                    i += 1;
                    if !digit(i) {
                        text.push(cs[i]);
                        i += 1;
                    }
                    while digit(i) {
                        text.push(cs[i]);
                        i += 1;
                    }
                }
                let at = || position(&cs, start);
                let suffix: String = cs[i..].iter().take_while(|&&c| continues(c)).collect();
                if !suffix.is_empty() {
                    return Err(format!("{}: '{text}{suffix}': a literal takes no suffix (integers have no width), so write {text}", at()));
                }
                if float {
                    let x: f64 = text.parse().map_err(|_| format!("{}: '{text}' is not a float", at()))?;
                    Tok::Lit(Scalar::float(x))
                } else if text.starts_with('-') {
                    let n: i64 = text.parse().map_err(|_| format!("{}: '{text}' does not fit in an Int (an i64)", at()))?;
                    Tok::Lit(Scalar::Int(n))
                } else {
                    let n: u64 = text.parse().map_err(|_| format!("{}: '{text}' does not fit in an Int (an i64)", at()))?;
                    Tok::Num(n)
                }
            }
            _ => {
                byte += cs[upto..i].iter().map(|c| c.len_utf8()).sum::<usize>();
                upto = i;
                match ident(&s[byte..]) {
                    Some((name, rest)) => {
                        let end = s.len() - rest.len();
                        i += s[byte..end].chars().count();
                        (upto, byte) = (i, end);
                        Tok::Ident(name.into_owned())
                    }
                    None if c == '_' => {
                        i += 1;
                        Tok::Wild
                    }
                    // the code point too, as the character may not show, or may join the quote before it
                    None if !c.is_ascii() => return Err(format!("{}: unexpected character '{c}' (U+{:04X})", position(&cs, start), c as u32)),
                    None => return Err(format!("{}: unexpected character '{c}'", position(&cs, start))),
                }
            }
        };
        toks.push(tok);
        starts.push(start);
    }
    Ok((toks, starts))
}

// ----- AST ---------------------------------------------------------------

/// an irrefutable pattern: a name, `_`, or a tuple of patterns, each perhaps ascribed a shape.
/// Refutable matching (a sum's lane) is `match`'s job, never a pattern's.
enum Pat {
    Name(String),
    Wild,
    Tuple(Vec<Pat>),
    Typed(Box<Pat>, Pattern, Option<String>), // `p : S`: the pattern, what it and its ascription want together, and S if a struct
}

enum Apply {
    Op(String, Option<u64>),
    Field(usize), // `.N`
    Map(Pat, Box<E>),
    Fold(Pat, Box<E>), // (B, List<A>) folded by a binary body; the lambda's tuple pattern is (acc, x)
    Scan(Pat, Box<E>), // (B, List<A>) scanned by a binary body; inclusive running accumulator
    FoldScan(Pat, Box<E>), // (T, List<A>) -> (T, List<R>); body (acc, x) -> (new state, output R)
    MapVariant(usize, Pat, Box<E>),
    Match(Vec<(usize, Pat, E)>), // arms (tag, binding, body) -> MapSum + Unwrap
    Inject(usize, Vec<Option<Shape>>), // tag + the declared lane shapes (the filled one may be open) -> Op::Inject
    Call(Graph<NumOp>), // `call name`: the graph the scope binds to `name`, grafted onto the value
    Check(Pattern, Option<String>), // `: S`: the value has this shape (`_` a hole); typing fails otherwise. S if a struct
}

/// a constant in a list literal, before the literal's shape is known: an empty list's element
/// shape may come from the elements beside it.
enum Const {
    Leaf(Scalar),
    Tuple(Vec<Const>), // `()` is the unit
    List(Vec<Const>),
    Typed(Box<Const>, Pattern), // `c : S`
}

enum E {
    Var(String, String), // the name, and its source position for errors
    Lit(Root),          // a typed constant or a string, filled to the length of its scope's input
    Tuple(Vec<E>),
    Let(Pat, Box<E>, Box<E>),
    Pipe(Box<E>, Apply),
}

// ----- parser ------------------------------------------------------------

/// The `enum`, `type` and `struct` declarations: compile-time tables, so names resolve at parse
/// and erase from the AST, and the core stays positional. Two enums may declare the same variant
/// name; a use of a shared name says which enum it means, `Foo::Bar`, as nothing is typed while
/// parsing. A field name is always read through its struct, so structs need no such rule.
#[derive(Clone, Default)]
struct Enums {
    decls: HashMap<String, Vec<(String, Option<Shape>)>>, // enum -> its variants and payload shapes (if declared), in tag order
    owners: HashMap<String, Vec<String>>,                 // variant -> the enums declaring it, in order
    aliases: HashMap<String, Shape>,                      // alias -> its erased shape
    structs: HashMap<String, Vec<(String, Pattern, Option<String>)>>, // struct -> its fields, their shapes, and the struct each is, if one
}

/// A name the shape grammar reads before any declaration (`shape_pattern`), so a declared enum
/// or alias of that name would be silently ignored where it is used.
fn built_in_free(name: &str) -> Result<(), String> {
    match name {
        "int" | "float" | "List" | "u8" | "u16" | "u32" | "u64" | "i8" | "i16" | "i32" | "i64" | "f32" | "f64" =>
            Err(format!("'{name}' is a built-in shape and cannot be declared")),
        _ => Ok(()),
    }
}

impl Enums {
    /// whether `name` may be declared: it is not built in, and no enum, alias or struct has it.
    fn fresh(&self, name: &str) -> Result<(), String> {
        built_in_free(name)?;
        if self.decls.contains_key(name) || self.aliases.contains_key(name) || self.structs.contains_key(name) {
            return Err(format!("duplicate type '{name}'"));
        }
        Ok(())
    }

    fn declare(&mut self, name: String, vs: Vec<(String, Option<Shape>)>) -> Result<(), String> {
        self.fresh(&name)?;
        for (k, (v, _)) in vs.iter().enumerate() {
            if vs[..k].iter().any(|(w, _)| w == v) {
                return Err(format!("enum '{name}' declares '{v}' twice"));
            }
        }
        for (v, _) in &vs {
            self.owners.entry(v.clone()).or_default().push(name.clone());
        }
        self.decls.insert(name, vs);
        Ok(())
    }

    /// the tag of variant `v`, and its enum: enum `e` if the use names it (`e::v`), else the one
    /// enum that declares `v`.
    fn tag(&self, e: Option<&str>, v: &str) -> Result<(usize, &str), String> {
        let e = match (e, self.owners.get(v).map(Vec::as_slice)) {
            (Some(e), _) => e,
            (None, Some([e])) => e.as_str(),
            (None, Some(es)) => {
                let paths: Vec<String> = es.iter().map(|e| format!("{e}::{v}")).collect();
                return Err(format!("'{v}' is a variant of {}: write {}", es.join(" and "), paths.join(" or ")));
            }
            (None, None) => return Err(format!("unknown variant '{v}'")),
        };
        let (e, vs) = self.decls.get_key_value(e).ok_or_else(|| format!("unknown enum '{e}'"))?;
        let tag = vs.iter().position(|(w, _)| w == v).ok_or_else(|| format!("enum '{e}' has no variant '{v}'"))?;
        Ok((tag, e.as_str()))
    }

    /// A named shape as a pattern. An enum variant without a payload shape is a hole.
    fn pattern(&self, e: &str) -> Result<Pattern, String> {
        if let Some(shape) = self.aliases.get(e) { return Ok(Pattern::from(shape)); }
        if let Some(fs) = self.structs.get(e) { return Ok(Pattern::Tuple(fs.iter().map(|(_, p, _)| p.clone()).collect())); }
        let vs = self.decls.get(e).ok_or_else(|| format!("unknown enum '{e}'"))?;
        Ok(Pattern::Sum(vs.iter().map(|(_, s)| s.as_ref().map_or(Pattern::Any, Pattern::from)).collect()))
    }

    /// field `f` of struct `s`: its position.
    fn field(&self, s: &str, f: &str) -> Result<usize, String> {
        let fs = self.structs.get(s).ok_or_else(|| format!("unknown struct '{s}'"))?;
        fs.iter().position(|(g, _, _)| g == f).ok_or_else(|| format!("struct '{s}' has no field '{f}'"))
    }

    /// the struct that field `i` of struct `s` is declared as, if `s` is a struct and the field one.
    fn field_struct(&self, s: Option<&str>, i: usize) -> Option<String> {
        self.structs.get(s?)?.get(i)?.2.clone()
    }

    /// the lane shapes of enum `e` for an `inject` into lane `tag`: that lane's as declared, if it
    /// is, and every other lane's, which must be.
    fn lanes(&self, e: &str, tag: usize) -> Result<Vec<Option<Shape>>, String> {
        let vs = self.decls.get(e).ok_or_else(|| format!("unknown enum '{e}'"))?;
        for (k, (v, s)) in vs.iter().enumerate() {
            if k != tag && s.is_none() {
                let filled = &vs[tag].0;
                return Err(format!(
                    "inject {filled}: enum '{e}' declares no payload shape for '{v}', whose empty lane needs one"
                ));
            }
        }
        Ok(vs.iter().map(|(_, s)| s.clone()).collect())
    }
}

struct P<'a> {
    toks: Vec<Tok>,
    i: usize,
    source_len: usize,
    lines: Vec<usize>, // char offset after each newline, including the first line
    starts: Vec<usize>, // char offset of each token
    seen: std::cell::Cell<usize>, // the last token looked at, where a parse error is reported
    enums: Enums,                             // the scope's, and then the program's own
    words: &'a HashMap<String, Graph<NumOp>>, // the scope's words, which `call` reaches
    named: Vec<(String, Option<String>)>,     // the names in scope, innermost last, and the struct each is known to be
}

impl<'a> P<'a> {
    /// a parser over `src`, its tables starting as `scope`'s.
    fn new(src: &str, scope: &'a Scope) -> Result<Self, String> {
        let (toks, starts) = lex(src)?;
        let source_len = src.chars().count();
        let lines = std::iter::once(0).chain(src.chars().enumerate()
            .filter_map(|(i, c)| (c == '\n').then_some(i + 1))).collect();
        Ok(P {
            toks,
            i: 0,
            source_len,
            lines,
            starts,
            seen: std::cell::Cell::new(0),
            enums: scope.enums.clone(),
            words: &scope.words,
            named: Vec::new(),
        })
    }

    /// `f` over the whole input: an error is placed at the last token looked at, and tokens left
    /// over are an error.
    fn whole<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T, String>) -> Result<T, String> {
        let t = f(self).map_err(|e| format!("{}: {e}", self.at(self.seen.get())))?;
        if self.i != self.toks.len() {
            return Err(format!("{}: unexpected {:?}", self.at(self.i), self.toks[self.i]));
        }
        Ok(t)
    }

    fn peek(&self) -> Option<&Tok> {
        self.seen.set(self.i);
        self.toks.get(self.i)
    }
    fn bump(&mut self) -> Option<Tok> {
        self.seen.set(self.i);
        let t = self.toks.get(self.i).cloned();
        if t.is_some() {
            self.i += 1;
        }
        t
    }
    fn eat(&mut self, t: &Tok) -> Result<(), String> {
        if self.peek() == Some(t) {
            self.i += 1;
            Ok(())
        } else {
            Err(format!("expected {t:?}, found {:?}", self.peek()))
        }
    }
    fn ident(&mut self) -> Result<String, String> {
        match self.bump() {
            Some(Tok::Ident(s)) => Ok(s),
            other => Err(format!("expected an identifier, found {other:?}")),
        }
    }
    fn num(&mut self) -> Result<u64, String> {
        match self.bump() {
            Some(Tok::Num(n)) => Ok(n),
            other => Err(format!("expected a number, found {other:?}")),
        }
    }
    fn is_kw(&self, s: &str) -> bool {
        self.peek() == Some(&Tok::Ident(s.to_string()))
    }

    fn expr(&mut self) -> Result<E, String> {
        if self.is_kw("let") {
            self.bump();
            let pat = self.pat()?;
            self.eat(&Tok::Eq)?;
            let bound = self.expr()?;
            self.kw_in()?;
            let mark = self.named.len();
            self.bind_names(&pat, self.struct_of(&bound));
            let body = self.expr()?;
            self.named.truncate(mark);
            Ok(E::Let(pat, Box::new(bound), Box::new(body)))
        } else if self.is_kw("enum") || self.is_kw("type") || self.is_kw("struct") {
            // An enum, alias or struct declaration fills
            // the tables and parses on into the body, leaving no AST node behind.
            self.declaration()?;
            self.kw_in()?;
            self.expr()
        } else {
            self.pipe()
        }
    }

    /// An alias names a fully resolved shape; like enums, it can use earlier declarations.
    fn declaration(&mut self) -> Result<(), String> {
        if self.is_kw("struct") { return self.struct_decl(); }
        if !self.is_kw("type") { return self.enum_decl(); }
        self.bump();
        let name = self.ident()?;
        self.enums.fresh(&name)?;
        self.eat(&Tok::Eq)?;
        let shape = self.shape()?;
        self.enums.aliases.insert(name, shape);
        Ok(())
    }

    /// `enum Name = V0 shape? | V1 shape? | …`, into the tables. A payload shape is needed only
    /// where the sum is BUILT by `inject`, and then only for the lanes it does not fill (they are
    /// built empty at those shapes; the filled lane may take its payload's); `branch Name` /
    /// `match` / `map_variant` read just the tags.
    fn enum_decl(&mut self) -> Result<(), String> {
        if !self.is_kw("enum") {
            return Err(format!("expected 'enum', found {:?}", self.peek()));
        }
        self.bump();
        let name = self.ident()?;
        self.eat(&Tok::Eq)?;
        let mut vs = vec![self.variant_decl()?];
        while self.peek() == Some(&Tok::Bar) {
            self.bump();
            vs.push(self.variant_decl()?);
        }
        self.enums.declare(name, vs)
    }

    /// `struct Name = { f: shape, … }`, into the tables: at least one field, each named once. A
    /// field's shape may have holes, as an ascription's may (an enum variant with no payload).
    fn struct_decl(&mut self) -> Result<(), String> {
        self.bump();
        let name = self.ident()?;
        self.enums.fresh(&name)?;
        self.eat(&Tok::Eq)?;
        self.eat(&Tok::LBrace)?;
        let mut fs: Vec<(String, Pattern, Option<String>)> = Vec::new();
        loop {
            let f = self.ident()?;
            if fs.iter().any(|(g, _, _)| *g == f) {
                return Err(format!("struct '{name}' declares '{f}' twice"));
            }
            self.eat(&Tok::Colon)?;
            let s = self.struct_ahead();
            fs.push((f, self.shape_pattern()?, s));
            if self.peek() != Some(&Tok::Comma) { break; }
            self.bump();
        }
        self.eat(&Tok::RBrace)?;
        self.enums.structs.insert(name, fs);
        Ok(())
    }

    /// the struct a shape about to be read names, when the shape is one by name.
    fn struct_ahead(&self) -> Option<String> {
        match self.peek() {
            Some(Tok::Ident(k)) if self.enums.structs.contains_key(k) => Some(k.clone()),
            _ => None,
        }
    }

    /// the struct `e` is known to be: a name bound to one, an ascription naming one (as a
    /// construction ends in), or a field declared as one.
    fn struct_of(&self, e: &E) -> Option<String> {
        match e {
            E::Var(x, _) => self.named.iter().rev().find(|(y, _)| y == x)?.1.clone(),
            E::Pipe(_, Apply::Check(_, s)) => s.clone(),
            E::Pipe(inner, Apply::Field(i)) => self.enums.field_struct(self.struct_of(inner).as_deref(), *i),
            _ => None,
        }
    }

    /// bring the names `pat` binds into scope, each with the struct it is known to be: its own
    /// ascription's, or the field of `s` it takes apart.
    fn bind_names(&mut self, pat: &Pat, s: Option<String>) {
        match pat {
            Pat::Name(x) => self.named.push((x.clone(), s)),
            Pat::Wild => {}
            Pat::Typed(p, _, t) => self.bind_names(p, t.clone().or(s)),
            Pat::Tuple(ps) => {
                for (i, p) in ps.iter().enumerate() {
                    let t = self.enums.field_struct(s.as_deref(), i);
                    self.bind_names(p, t);
                }
            }
        }
    }

    /// the source position of token `k` (or of the end of input).
    fn at(&self, k: usize) -> String {
        let offset = self.starts.get(k).copied().unwrap_or(self.source_len);
        let line = self.lines.partition_point(|&start| start <= offset);
        format!("{}:{}", line, offset - self.lines[line - 1] + 1)
    }

    /// a binding pattern, used by `let` and lambda parameters alike, perhaps ascribed a shape:
    /// `(acc : (int, int), x : int)`. The ascription and the pattern's own nesting make one check.
    fn pat(&mut self) -> Result<Pat, String> {
        let p = self.bare_pat()?;
        if self.peek() != Some(&Tok::Colon) {
            return Ok(p);
        }
        self.bump();
        let named = self.struct_ahead();
        let s = self.shape_pattern()?;
        let both = p.pattern().meet(&s).ok_or_else(|| format!("the pattern {} cannot be {s}", p.pattern()))?;
        Ok(Pat::Typed(Box::new(p), both, named))
    }

    /// a pattern without its ascription.
    fn bare_pat(&mut self) -> Result<Pat, String> {
        if self.peek() == Some(&Tok::LParen) {
            self.bump();
            // `()`, the tuple with no fields: the unit, which binds nothing
            if self.peek() == Some(&Tok::RParen) {
                self.bump();
                return Ok(Pat::Tuple(Vec::new()));
            }
            let mut pats = vec![self.pat()?];
            while self.peek() == Some(&Tok::Comma) {
                self.bump();
                pats.push(self.pat()?);
            }
            self.eat(&Tok::RParen)?;
            Ok(Pat::Tuple(pats))
        } else if self.peek() == Some(&Tok::Wild) {
            self.bump();
            Ok(Pat::Wild)
        } else {
            let name = self.ident()?;
            if self.peek() == Some(&Tok::LBrace) { return self.struct_pat(name); }
            Ok(Pat::Name(name))
        }
    }

    /// `Name { f, g = p, .. }`: struct `Name` taken apart by field names, a tuple pattern in
    /// declared order, ascribed the struct. Without `..` every field is named.
    fn struct_pat(&mut self, name: String) -> Result<Pat, String> {
        let p = Pat::Tuple(self.by_field(&name, Self::pat, |f, _| Pat::Name(f), Some(|| Pat::Wild))?);
        let both = p.pattern().meet(&self.enums.pattern(&name)?).ok_or_else(|| format!("the pattern {} cannot be {name}", p.pattern()))?;
        Ok(Pat::Typed(Box::new(p), both, Some(name)))
    }

    /// the `{ f = x, g, … }` after struct `name`'s name, each field named once: `x` read by
    /// `item`, a bare `g` (and its position) made by `bare`. Every field is named, unless `rest`
    /// allows a closing `..`, which stands for the others. The items in declared order.
    fn by_field<T>(&mut self, name: &str, item: fn(&mut Self) -> Result<T, String>, bare: fn(String, String) -> T, rest: Option<fn() -> T>) -> Result<Vec<T>, String> {
        let fs: Vec<String> = self.enums.structs.get(name).ok_or_else(|| format!("unknown struct '{name}'"))?.iter().map(|(f, _, _)| f.clone()).collect();
        self.eat(&Tok::LBrace)?;
        let (mut items, mut others): (Vec<Option<T>>, Option<fn() -> T>) = (fs.iter().map(|_| None).collect(), None);
        loop {
            if rest.is_some() && self.peek() == Some(&Tok::Dot) {
                self.bump();
                self.eat(&Tok::Dot)?;
                others = rest;
                break;
            }
            let at = self.at(self.i);
            let f = self.ident()?;
            let i = fs.iter().position(|g| *g == f).ok_or_else(|| format!("struct '{name}' has no field '{f}'"))?;
            let x = if self.peek() == Some(&Tok::Eq) { self.bump(); item(self)? } else { bare(f.clone(), at) };
            if items[i].replace(x).is_some() {
                return Err(format!("{name} {{ … }} names '{f}' twice"));
            }
            if self.peek() != Some(&Tok::Comma) { break; }
            self.bump();
        }
        self.eat(&Tok::RBrace)?;
        items.into_iter().zip(&fs).map(|(x, f)| x.or_else(|| others.map(|o| o())).ok_or_else(|| format!("{name} {{ … }} does not name '{f}'"))).collect()
    }

    /// the `in` that closes a `let` or `enum` header (an identifier, not a token, so `eat` can't).
    fn kw_in(&mut self) -> Result<(), String> {
        if !self.is_kw("in") {
            return Err(format!("expected 'in', found {:?}", self.peek()));
        }
        self.bump();
        Ok(())
    }

    /// one `Name shape?` of an `enum` declaration.
    fn variant_decl(&mut self) -> Result<(String, Option<Shape>), String> {
        let v = self.ident()?;
        let shape = match self.peek() {
            Some(Tok::LParen) | Some(Tok::Wild) => Some(self.shape()?),
            Some(Tok::Ident(k)) if k != "in" => Some(self.shape()?),
            _ => None,
        };
        Ok((v, shape))
    }

    /// a payload shape in an `enum` declaration: a shape with no holes, where an ENUM names an
    /// earlier, fully-shaped enum or alias (so sums nest, but never recursively).
    fn shape(&mut self) -> Result<Shape, String> {
        let p = self.shape_pattern()?;
        p.whole().ok_or_else(|| {
            format!("the payload shape {p} has a hole: a `_`, or an enum variant with no declared payload")
        })
    }

    /// a shape, perhaps with holes, as an ascription writes it:
    ///   shape = 'int' | 'float' | '()' | '(' shape (',' shape)* ')' | 'List' '(' shape ')' | ENUM | '_'
    /// where ENUM names an enum or alias, a variant without a payload shape being a hole.
    fn shape_pattern(&mut self) -> Result<Pattern, String> {
        match self.bump() {
            Some(Tok::LParen) => {
                if self.peek() == Some(&Tok::RParen) {
                    self.bump();
                    return Ok(Pattern::Tuple(Vec::new()));
                }
                let mut fields = vec![self.shape_pattern()?];
                while self.peek() == Some(&Tok::Comma) {
                    self.bump();
                    fields.push(self.shape_pattern()?);
                }
                self.eat(&Tok::RParen)?;
                Ok(Pattern::Tuple(fields))
            }
            Some(Tok::Wild) => Ok(Pattern::Any),
            Some(Tok::Ident(k)) => match k.as_str() {
                "int" => Ok(Pattern::Int),
                "float" => Ok(Pattern::Float),
                "u8" | "u16" | "u32" | "u64" | "i8" | "i16" | "i32" | "i64" | "f32" | "f64" => {
                    Err(format!("'{k}' is retired: an integer is `int` (its width is storage), a float `float`"))
                }
                "List" => {
                    self.eat(&Tok::LParen)?;
                    let inner = self.shape_pattern()?;
                    self.eat(&Tok::RParen)?;
                    Ok(Pattern::List(Box::new(inner)))
                }
                e => self.enums.pattern(e),
            },
            other => Err(format!("expected a shape, found {other:?}")),
        }
    }

    /// a variant tag at a use site: a literal number, or a declared variant name — which also
    /// names its enum, so `inject` by name knows the whole sum it builds. A name two enums declare
    /// is written with its enum, `Foo::Bar`.
    fn variant(&mut self) -> Result<(usize, Option<String>), String> {
        match self.bump() {
            Some(Tok::Num(n)) => Ok((n as usize, None)),
            Some(Tok::Ident(v)) => {
                let (e, v) = if self.peek() == Some(&Tok::PathSep) {
                    self.bump();
                    (Some(v), self.ident()?)
                } else {
                    (None, v)
                };
                let (tag, e) = self.enums.tag(e.as_deref(), &v)?;
                Ok((tag, Some(e.to_string())))
            }
            other => Err(format!("expected a variant tag, found {other:?}")),
        }
    }

    fn pipe(&mut self) -> Result<E, String> {
        let mut e = self.atom()?;
        // a value is followed by its stages by juxtaposition; the chain runs until a token that
        // cannot begin a stage — in particular the `let` body's `in`, the one identifier that can
        // legally follow a complete pipe without being an op.
        while self.starts_apply() {
            let ap = self.apply(&e)?;
            e = E::Pipe(Box::new(e), ap);
        }
        Ok(e)
    }

    /// whether the next token can begin a pipe stage — a `.N` projection, an ascription `: S`, or
    /// any identifier other than the chain-terminating `in`.
    fn starts_apply(&self) -> bool {
        match self.peek() {
            Some(Tok::Dot) | Some(Tok::Colon) => true,
            Some(Tok::Ident(k)) => k != "in",
            _ => false,
        }
    }

    /// the stage after `e`, which `.f` reads to find its struct.
    fn apply(&mut self, e: &E) -> Result<Apply, String> {
        // `.N` after any value projects field N; `.f` projects field `f` of a value known to be a struct.
        if let Some(Tok::Dot) = self.peek() {
            self.bump();
            if let Some(Tok::Ident(_)) = self.peek() {
                let f = self.ident()?;
                let s = self.struct_of(e).ok_or_else(|| {
                    format!("'.{f}' reads a field by name, so the value must be known to be a struct: ascribe it, as in x : Name -> x.{f}, or x : Name .{f}")
                })?;
                return Ok(Apply::Field(self.enums.field(&s, &f)?));
            }
            return Ok(Apply::Field(self.num()? as usize));
        }
        // `: S` after any value checks its shape.
        if let Some(Tok::Colon) = self.peek() {
            self.bump();
            let named = self.struct_ahead();
            return Ok(Apply::Check(self.shape_pattern()?, named));
        }
        let name = self.ident()?;
        match name.as_str() {
            "map" => { let (x, body) = self.lambda()?; Ok(Apply::Map(x, Box::new(body))) }
            // fold / scan: the value is a pair (seed, list); the lambda destructures (acc, x).
            "fold" => { let (x, body) = self.lambda()?; Ok(Apply::Fold(x, Box::new(body))) }
            "scan" => { let (x, body) = self.lambda()?; Ok(Apply::Scan(x, Box::new(body))) }
            "foldscan" => { let (x, body) = self.lambda()?; Ok(Apply::FoldScan(x, Box::new(body))) }
            "map_variant" => {
                let (k, _) = self.variant()?;
                let (x, body) = self.lambda()?;
                Ok(Apply::MapVariant(k, x, Box::new(body)))
            }
            // match: one arm per variant — `match (k0 (x -> b0), k1 (y -> b1), …)`.
            "match" => {
                self.eat(&Tok::LParen)?;
                let mut arms = Vec::new();
                loop {
                    let (k, _) = self.variant()?;
                    let (x, body) = self.lambda()?;
                    arms.push((k, x, body));
                    if self.peek() == Some(&Tok::Comma) {
                        self.bump();
                    } else {
                        break;
                    }
                }
                self.eat(&Tok::RParen)?;
                Ok(Apply::Match(arms))
            }
            // inject: construct a sum — `inject Variant`, the payload going to that variant's lane
            // of its enum, whose every other lane must declare a payload shape (they are built empty
            // at those shapes). The filled lane's shape, if the enum leaves it open, is the
            // payload's. No numeric form: a sum is only ever built from a declaration.
            "inject" => {
                let (tag, e) = self.variant()?;
                let Some(e) = e else { return Err("inject needs a declared variant name".into()) };
                Ok(Apply::Inject(tag, self.enums.lanes(&e, tag)?))
            }
            // call: a word the host bound in the scope (`Scope::word`). Only `call` reaches the
            // scope's words, so they and corgi's own never collide.
            "call" => {
                let w = self.ident()?;
                let g = self.words.get(&w).ok_or_else(|| format!("no word '{w}' in scope"))?;
                Ok(Apply::Call(g.clone()))
            }
            // split: the delimiter is a one-byte string literal (`split ","`), not a bare number —
            // it names a byte, not a count.
            "split" => match self.bump() {
                Some(Tok::Str(bytes)) if bytes.len() == 1 => {
                    Ok(Apply::Op(name, Some(bytes[0] as u64)))
                }
                other => Err(format!("split expects a one-byte string delimiter, found {other:?}")),
            },
            // branch: the lane count is a literal, or an enum name standing for its arity.
            "branch" => {
                let lanes = match self.bump() {
                    Some(Tok::Num(n)) => n,
                    Some(Tok::Ident(e)) => {
                        self.enums.decls.get(&e).ok_or_else(|| format!("unknown enum '{e}'"))?.len() as u64
                    }
                    other => return Err(format!("expected a lane count or enum, found {other:?}")),
                };
                Ok(Apply::Op(name, Some(lanes)))
            }
            _ if takes_num(&name) => Ok(Apply::Op(name, Some(self.num()?))),
            // a retired spelling points at its replacement, whatever follows it (`cast 32`)
            _ if retired(&name).is_some() => Err(retired(&name).unwrap_or_default()),
            // `and` takes its mask optionally: `x and 255`, or the pair form `(x, y) and`.
            "and" if matches!(self.peek(), Some(Tok::Num(_))) => Ok(Apply::Op(name, Some(self.num()?))),
            "field" => Err("projection is `.N`, as in x .1".into()),
            _ if name == "lit" || name.starts_with("lit_") => {
                Err("a constant is a literal, as in 5, -3 or 0.5".into())
            }
            _ if matches!(self.peek(), Some(Tok::Num(_))) => {
                Err(format!("'{name}' takes no number; a constant operand goes in the pair, as in (x, 1) {name}"))
            }
            _ => Ok(Apply::Op(name, None)),
        }
    }

    fn lambda(&mut self) -> Result<(Pat, E), String> {
        // a lambda is `(pat -> body)`; the `->` is the marker (no `fun` keyword). The pattern mirrors
        // `let`: a tuple pattern destructures the parameter.
        self.eat(&Tok::LParen)?;
        let x = self.pat()?;
        self.eat(&Tok::Arrow)?;
        let mark = self.named.len();
        self.bind_names(&x, None);
        let body = self.expr()?;
        self.named.truncate(mark);
        self.eat(&Tok::RParen)?;
        Ok((x, body))
    }

    fn atom(&mut self) -> Result<E, String> {
        match self.peek() {
            Some(Tok::LParen) => {
                self.bump();
                // `()`, the tuple with no fields: the unit value
                if self.peek() == Some(&Tok::RParen) {
                    self.bump();
                    return Ok(E::Tuple(Vec::new()));
                }
                let mut es = vec![self.expr()?];
                while self.peek() == Some(&Tok::Comma) {
                    self.bump();
                    es.push(self.expr()?);
                }
                self.eat(&Tok::RParen)?;
                Ok(E::Tuple(es))
            }
            Some(Tok::Ident(_)) => {
                let at = self.at(self.i);
                let name = self.ident()?;
                if self.peek() == Some(&Tok::LBrace) { return self.construct(name); }
                Ok(E::Var(name, at))
            }
            Some(Tok::Lit(_)) => {
                let Some(Tok::Lit(v)) = self.bump() else { unreachable!() };
                Ok(E::Lit(scalar(v)))
            }
            Some(Tok::Str(_)) => {
                let Some(Tok::Str(bytes)) = self.bump() else { unreachable!() };
                let mut h = Heap::new();
                let n = bytes.len();
                let data = h.u8(bytes);
                let list = h.list_stride(n, 1, data)?;
                Ok(E::Lit(publish(&mut h, list)?))
            }
            Some(&Tok::Num(n)) => {
                self.bump();
                let n = i64::try_from(n).map_err(|_| format!("{n} does not fit in an Int (an i64)"))?;
                Ok(E::Lit(scalar(Scalar::Int(n))))
            }
            // Keep a list literal as one constant, including shape inference across empty sublists.
            Some(Tok::ComputedList) => self.computed_list(),
            Some(Tok::LBracket) => {
                let start = self.i;
                let Ok(list) = self.constant() else {
                    self.i = start;
                    return self.computed_list();
                };
                let p = list.pattern()?;
                let shape = p.whole().ok_or_else(|| {
                    format!("the list literal's shape {p} has a hole: an empty list takes its shape from the elements beside it, or from an ascription, as in [] : List(int)")
                })?;
                let mut h = Heap::new();
                let v = column(&mut h, &[&list], &shape);
                Ok(E::Lit(publish(&mut h, v)?))
            }
            other => Err(format!("expected an expression, found {other:?}")),
        }
    }

    /// Build one singleton per expression and append them all at once.
    fn computed_list(&mut self) -> Result<E, String> {
        self.bump(); // [
        let op = |e, name: &str| E::Pipe(Box::new(e), Apply::Op(name.into(), None));
        let mut items = vec![op(self.expr()?, "enlist")];
        while self.peek() == Some(&Tok::Comma) {
            self.bump();
            items.push(op(self.expr()?, "enlist"));
        }
        self.eat(&Tok::RBracket)?;
        Ok(if items.len() == 1 { items.remove(0) } else { op(E::Tuple(items), "append") })
    }

    /// `Name { f = e, g, … }`: the tuple of struct `Name`'s fields in declared order, each given
    /// once (`g` short for `g = g`), checked to be the struct.
    fn construct(&mut self, name: String) -> Result<E, String> {
        let es = self.by_field(&name, Self::expr, E::Var, None)?;
        Ok(E::Pipe(Box::new(E::Tuple(es)), Apply::Check(self.enums.pattern(&name)?, Some(name))))
    }

    /// a constant in a list literal, perhaps ascribed: a number, a string, `()`, or a tuple or
    /// list of constants.
    fn constant(&mut self) -> Result<Const, String> {
        let c = match self.bump() {
            Some(Tok::Num(n)) => {
                Const::Leaf(Scalar::Int(i64::try_from(n).map_err(|_| format!("{n} does not fit in an Int (an i64)"))?))
            }
            Some(Tok::Lit(v)) => Const::Leaf(v),
            Some(Tok::Str(bytes)) => Const::List(bytes.into_iter().map(|b| Const::Leaf(Scalar::Int(b as i64))).collect()),
            Some(Tok::LParen) => Const::Tuple(self.constants(Tok::RParen)?),
            Some(Tok::LBracket) => {
                let start = self.i - 1;
                // Mark each enclosing list on the way out so nested expressions like [[[x]]]
                // do not retry the same literal parse at every depth.
                let items = self.constants(Tok::RBracket).inspect_err(|_| self.toks[start] = Tok::ComputedList)?;
                Const::List(items)
            }
            other => return Err(format!("expected a constant, found {other:?}")),
        };
        if self.peek() != Some(&Tok::Colon) {
            return Ok(c);
        }
        self.bump();
        Ok(Const::Typed(Box::new(c), self.shape_pattern()?))
    }

    /// the constants up to the closing token, separated by commas (the opening one is read).
    fn constants(&mut self, close: Tok) -> Result<Vec<Const>, String> {
        let mut cs = Vec::new();
        if self.peek() == Some(&close) {
            self.bump();
            return Ok(cs);
        }
        loop {
            cs.push(self.constant()?);
            match self.bump() {
                Some(Tok::Comma) => {}
                Some(t) if t == close => return Ok(cs),
                other => {
                    let close = if close == Tok::RBracket { ']' } else { ')' };
                    return Err(format!(
                        "expected ',' or '{close}' in a list literal, found {other:?}"
                    ));
                }
            }
        }
    }
}

// ----- lowering ----------------------------------------------------------

type Env = HashMap<String, usize>;

/// The environment key of the scope's input, which constants are filled to the length of. It
/// can't collide with a name: identifiers never contain a space.
const ROOT: &str = " root";

/// Check the whole pattern once. The body's constants take their length from the checked
/// value, and a name for that value reads through the check. Bind the pattern last so its
/// fields can shadow that name, as in `let (p, q) = p in ...`.
fn bind(pat: &Pat, mut id: usize, source: Option<&str>, env: &mut Env, b: &mut Builder<NumOp>) {
    let p = pat.pattern();
    if p != Pattern::Any {
        id = b.add(Op::Pattern(p), vec![id]);
        env.insert(ROOT.to_string(), id);
        if let Some(name) = source {
            env.insert(name.to_string(), id);
        }
    }
    bind_fields(pat, id, env, b);
}

/// bind a checked tuple pattern's names to its fields, and its sub-patterns' to theirs.
fn bind_fields(pat: &Pat, id: usize, env: &mut Env, b: &mut Builder<NumOp>) {
    match pat {
        Pat::Name(x) => {
            env.insert(x.clone(), id);
        }
        Pat::Wild => {}
        Pat::Typed(p, _, _) => bind_fields(p, id, env, b),
        Pat::Tuple(pats) => {
            for (i, sub) in pats.iter().enumerate() {
                if matches!(sub, Pat::Wild) { continue; }
                let fid = b.add(Op::Field(i), vec![id]);
                bind_fields(sub, fid, env, b);
            }
        }
    }
}

impl Pat {
    /// what this pattern wants of a value: the nesting of products it takes apart, and the
    /// shapes it is ascribed.
    fn pattern(&self) -> Pattern {
        match self {
            Pat::Name(_) | Pat::Wild => Pattern::Any,
            Pat::Tuple(pats) => Pattern::Tuple(pats.iter().map(Pat::pattern).collect()),
            Pat::Typed(_, p, _) => p.clone(),
        }
    }
}

impl Const {
    /// the constant without its ascriptions.
    fn bare(&self) -> &Const {
        match self {
            Const::Typed(c, _) => c.bare(),
            c => c,
        }
    }

    /// the shape the constant's text fixes: an empty list's elements are a hole until the
    /// elements beside it, or an ascription, fill it.
    fn pattern(&self) -> Result<Pattern, String> {
        Ok(match self {
            Const::Leaf(Scalar::Int(_)) => Pattern::Int,
            Const::Leaf(Scalar::Float(_)) => Pattern::Float,
            Const::Tuple(cs) => Pattern::Tuple(cs.iter().map(Const::pattern).collect::<Result<_, _>>()?),
            Const::List(cs) => {
                let mut elems = Pattern::Any;
                for c in cs {
                    let p = c.pattern()?;
                    elems = elems
                        .meet(&p)
                        .ok_or_else(|| format!("a list literal's elements differ in shape: {elems} and {p}"))?;
                }
                Pattern::List(Box::new(elems))
            }
            Const::Typed(c, s) => {
                let p = c.pattern()?;
                p.meet(s).ok_or_else(|| format!("a constant of shape {p} is not {s}"))?
            }
        })
    }
}

fn scalar(x: Scalar) -> Root {
    let mut h = Heap::new();
    let v = match x {
        Scalar::Int(n) if u8::try_from(n).is_ok() => h.u8(vec![n as u8]),
        Scalar::Int(n) => h.i64(vec![n]),
        Scalar::Float(_) => h.f64(vec![x.as_float().unwrap()]),
    };
    publish(&mut h, v).expect("one scalar fits the literal format")
}

/// Store fitting integer columns as bytes, so [97, 98] and "ab" agree.
fn column(h: &mut Heap, cs: &[&Const], shape: &Shape) -> Handle {
    let leaf = |c: &&Const| match c.bare() {
        Const::Leaf(x) => *x,
        _ => unreachable!("a constant of a leaf shape is a leaf"),
    };
    match shape {
        Shape::Opaque(_) => unreachable!("a literal has a concrete shape"),
        Shape::Int => {
            let xs: Vec<_> = cs.iter().map(|c| match leaf(c) {
                Scalar::Int(x) => x,
                Scalar::Float(_) => unreachable!("an Int constant"),
            }).collect();
            if xs.iter().all(|&x| u8::try_from(x).is_ok()) {
                h.u8(xs.into_iter().map(|x| x as u8).collect())
            } else { h.i64(xs) }
        }
        Shape::Float => h.f64(cs.iter().map(|c| leaf(c).as_float().expect("a Float constant")).collect()),
        Shape::Unit => h.unit(cs.len()),
        Shape::Prod(fields) => {
            let children: Vec<_> = fields
                .iter()
                .enumerate()
                .map(|(i, s)| {
                    let field: Vec<&Const> = cs.iter().map(|c| match c.bare() {
                        Const::Tuple(fs) => &fs[i],
                        _ => unreachable!("a constant of a product shape is a tuple"),
                    }).collect();
                    column(h, &field, s)
                })
                .collect();
            if children.is_empty() { h.unit(cs.len()) } else { h.prod(children) }
        }
        Shape::List(elem) => {
            let (mut items, mut ends) = (Vec::new(), Vec::with_capacity(cs.len()));
            for c in cs {
                let Const::List(xs) = c.bare() else { unreachable!("a constant of a list shape is a list") };
                items.extend(xs);
                ends.push(items.len());
            }
            let elems = column(h, &items, elem);
            h.list_with(ends, elems)
        }
        Shape::Sum(_) => unreachable!("no constant is a sum"),
    }
}

/// lower a lambda body into a closed sub-graph (its parameter is the body's `Input`).
fn lower_body(pat: &Pat, body: &E) -> Result<Graph<NumOp>, String> {
    let mut bb = Builder::default();
    let bin = bb.input();
    let mut benv = Env::new();
    benv.insert(ROOT.to_string(), bin);
    bind(pat, bin, None, &mut benv, &mut bb);
    let bout = lower(body, &benv, &mut bb)?;
    Ok(bb.finish(bout))
}

/// append `Tuple([out, out])` to a body `(T,A)->B`, making it `(T,A)->(B,B)` — the `FoldScan` body
/// that re-expresses `scan`: the new state and the emitted output are both the running accumulator.
fn dup_output(g: Graph<NumOp>) -> Graph<NumOp> {
    let out = g.output;
    let mut nodes = g.nodes;
    let tup = nodes.len();
    nodes.push(Node { kind: NodeKind::Tuple, inputs: vec![out, out] });
    Graph::new(nodes, tup)
}

fn lower(e: &E, env: &Env, b: &mut Builder<NumOp>) -> Result<usize, String> {
    match e {
        E::Var(name, at) => env.get(name).copied().ok_or_else(|| format!("{at}: unbound variable '{name}'")),
        // A body is closed, so every value in it has the length of the body's input: filling a
        // constant to that length is always right.
        E::Lit(v) => Ok(b.add(Op::Lit(v.clone()), vec![env[ROOT]])),
        // the tuple with no fields is the unit, as long as the scope's input
        E::Tuple(es) if es.is_empty() => Ok(b.add(Op::Unit, vec![env[ROOT]])),
        E::Tuple(es) => {
            let ids = es.iter().map(|x| lower(x, env, b)).collect::<Result<Vec<_>, _>>()?;
            Ok(b.tuple(ids))
        }
        E::Let(pat, bound, body) => {
            let id = lower(bound, env, b)?;
            let mut env2 = env.clone();
            let source = if let E::Var(name, _) = &**bound { Some(name.as_str()) } else { None };
            bind(pat, id, source, &mut env2, b);
            lower(body, &env2, b)
        }
        // `(c1, c2, ..) all`: every condition holds; `any`: one does. Normalize nonzero masks
        // to 1 before taking `min` or `max` along the tuple as written.
        E::Pipe(e, Apply::Op(name, None)) if name == "all" || name == "any" => {
            let E::Tuple(conds) = &**e else {
                return Err(format!("'{name}' takes a tuple of conditions, written out: (c1, c2, ..) {name}"));
            };
            let op = if name == "all" { CmpOp::Min } else { CmpOp::Max };
            let normalize = CmpOp::RelImm(Pred::Ne, Scalar::Int(0));
            let (first, rest) = conds.split_first().ok_or_else(|| format!("'{name}' of no conditions"))?;
            let first = lower(first, env, b)?;
            let mut acc = b.add(normalize.clone(), vec![first]);
            for c in rest {
                let c = lower(c, env, b)?;
                let c = b.add(normalize.clone(), vec![c]);
                let pair = b.tuple(vec![acc, c]);
                acc = b.add(op.clone(), vec![pair]);
            }
            Ok(acc)
        }
        E::Pipe(e, ap) => {
            let id = lower(e, env, b)?;
            match ap {

                Apply::Op(name, arg) if name.starts_with("try_") => {
                    let arity = match &**e { E::Tuple(es) => Some(es.len()), _ => None };
                    try_word(b, id, name, *arg, arity)
                }
                Apply::Op(name, None) if word(name).is_some() => {
                    Ok(b.graft(&parse_ml(word(name).expect("a word, by the guard"))?, id))
                }
                Apply::Op(name, arg) => Ok(b.add(resolve(name, *arg)?, vec![id])),
                Apply::Field(i) => Ok(b.add(Op::Field(*i), vec![id])),
                Apply::Map(x, body) => Ok(b.add(Op::MapList(Box::new(lower_body(x, body)?)), vec![id])),
                Apply::Fold(x, body) => Ok(b.add(Op::Fold(Box::new(lower_body(x, body)?)), vec![id])),
                // scan IS foldscan: a body `(a,x) -> b` becomes `(a,x) -> (b, b)` (state = output), and
                // the running-accumulator list is field 1 of the result. Measured identical to a
                // dedicated Scan, so `Op::Scan` is retired in favour of this lowering.
                Apply::Scan(x, body) => {
                    let fs = b.add(Op::FoldScan(Box::new(dup_output(lower_body(x, body)?))), vec![id]);
                    Ok(b.add(Op::Field(1), vec![fs]))
                }
                Apply::FoldScan(x, body) => {
                    Ok(b.add(Op::FoldScan(Box::new(lower_body(x, body)?)), vec![id]))
                }
                Apply::MapVariant(k, x, body) => {
                    Ok(b.add(Op::MapSum(vec![(*k, lower_body(x, body)?)]), vec![id]))
                }
                Apply::Match(arms) => {
                    let lowered = arms
                        .iter()
                        .map(|(k, x, body)| Ok((*k, lower_body(x, body)?)))
                        .collect::<Result<Vec<(usize, Graph<NumOp>)>, String>>()?;
                    let ms = b.add(Op::MapSum(lowered), vec![id]);
                    Ok(b.add(Op::Unwrap, vec![ms]))
                }
                Apply::Inject(tag, shapes) => Ok(b.add(Op::Inject(*tag, shapes.clone()), vec![id])),
                Apply::Call(g) => Ok(b.graft(g, id)),
                Apply::Check(Pattern::Any, _) => Ok(id),
                Apply::Check(p, _) => Ok(b.add(Op::Pattern(p.clone()), vec![id])),
            }
        }
    }
}

/// the checked ops, as words over the lossy ones: mark each row the op would lose something on,
/// `branch` the input on the mark, run the op on lane 0 and make lane 1 `()`. The result is a
/// `Sum{T | ()}` for the program to `match`. A row is marked when
/// - `(i, xs) try_get`: `i` is outside `0 .. xs len`;
/// - `(ps, xs) try_gather`: a position in `ps` is outside it (the least below 0, or the greatest at
///   `xs len` or past it);
/// - `(xs, ys, ..) try_zip`: any list's length differs from the first. A tuple not written out
///   must be a pair, checked by a pattern before reading its fields;
/// - `xs try_chunk k`: `xs len` leaves a remainder by `k` (the remainder is the mark).
fn try_word(b: &mut Builder<NumOp>, mut x: usize, name: &str, arg: Option<u64>, arity: Option<usize>) -> Result<usize, String> {
    use crate::ops::{ArithOp, BinOp, BitOp, CmpOp, Pred, Red};
    fn on(b: &mut Builder<NumOp>, op: impl Into<NumOp>, l: usize, r: usize) -> usize {
        let pair = b.tuple(vec![l, r]);
        b.add(op, vec![pair])
    }
    fn lit(b: &mut Builder<NumOp>, n: i64, like: usize) -> usize {
        b.add(Op::Lit(scalar(Scalar::Int(n))), vec![like])
    }
    // `i` outside `0 .. n`
    fn outside(b: &mut Builder<NumOp>, i: usize, n: usize) -> usize {
        let zero = lit(b, 0, i);
        let below = on(b, CmpOp::Rel(Pred::Lt), i, zero);
        let above = on(b, CmpOp::Rel(Pred::Ge), i, n);
        on(b, ArithOp::Bits(BitOp::Or), below, above)
    }
    let (op, mark): (NumOp, usize) = match name {
        "try_get" | "try_gather" => {
            let (ps, xs) = (b.add(Op::Field(0), vec![x]), b.add(Op::Field(1), vec![x]));
            let n = b.add(Op::Len, vec![xs]);
            let mark = if name == "try_get" {
                outside(b, ps, n)
            } else {
                // the least and the greatest position; an empty `ps` has neither, and its 0s are no mark
                let lo = b.add(ArithOp::Reduce(Red::Min), vec![ps]);
                let hi = b.add(ArithOp::Reduce(Red::Max), vec![ps]);
                let zero = lit(b, 0, lo);
                let below = on(b, CmpOp::Rel(Pred::Lt), lo, zero);
                let above = on(b, CmpOp::Rel(Pred::Ge), hi, n);
                let count = b.add(Op::Len, vec![ps]);
                let some = on(b, CmpOp::Rel(Pred::Gt), count, zero);
                let above = on(b, CmpOp::Min, above, some);
                on(b, ArithOp::Bits(BitOp::Or), below, above)
            };
            (Op::Gather.into(), mark)
        }
        "try_zip" => {
            let n = arity.unwrap_or_else(|| {
                x = b.add(Op::Pattern(Pattern::Tuple(vec![Pattern::Any; 2])), vec![x]);
                2
            });
            let first = b.add(Op::Field(0), vec![x]);
            let len = b.add(Op::Len, vec![first]);
            let mut mark = None;
            for i in 1..n {
                let field = b.add(Op::Field(i), vec![x]);
                let next = b.add(Op::Len, vec![field]);
                let differs = on(b, CmpOp::Rel(Pred::Ne), len, next);
                mark = Some(match mark {
                    None => differs,
                    Some(prev) => on(b, CmpOp::Max, prev, differs),
                });
            }
            // One list always agrees with itself; `len` still checks that it is a list.
            (Op::Zip.into(), mark.unwrap_or_else(|| lit(b, 0, len)))
        }
        "try_chunk" => {
            let k = arg.ok_or("try_chunk needs a width")?;
            if k == 0 {
                return Err("try_chunk width must be positive".into());
            }
            let n = b.add(Op::Len, vec![x]);
            let width = lit(b, k as i64, n);
            (Op::Chunk(k as usize).into(), on(b, ArithOp::Bin(BinOp::Rem), n, width))
        }
        other => return Err(format!("unknown op '{other}' (the checked ops are try_get, try_gather, try_zip and try_chunk)")),
    };
    let arm = |op: NumOp| {
        let mut bb = Builder::default();
        let i = bb.input();
        let out = bb.add(op, vec![i]);
        bb.finish(out)
    };
    let routed = on(b, Op::Branch(2), x, mark);
    Ok(b.add(Op::MapSum(vec![(0, arm(op)), (1, arm(Op::Unit.into()))]), vec![routed]))
}

/// The words written in corgi: each is source text whose `input` is the value the word applies to,
/// parsed and grafted where the program names it, so the optimizer sees through it.
fn word(name: &str) -> Option<&'static str> {
    Some(match name {
        "sort" => SORT,
        "dedup" => DEDUP,
        "group" => GROUP,
        "hash_group" => HASH_GROUP,
        "slices" => SLICES,
        "head" => HEAD,
        _ => return None,
    })
}

/// `sort`, `dedup` and `group` are words over `sort_by` (stable by key, a payload carried along, and
/// each element's run of equal keys), `adjacent`, `filter` and `cut`. `dedup` and `group` sort a
/// list key by reference, so that only the keys they keep are copied out.
///
/// `xs sort`: `sort_by` with a unit payload.
const SORT: &str = "
    let t = (input, input map (x -> x unit)) zip sort_by transpose in
    t.0
";

/// `xs dedup`: the sorted elements that start a run.
const DEDUP: &str = "
    let t = (input, input map (x -> x unit)) zip sort_by transpose in
    (t.2 adjacent, t.0) zip filter map (x -> x clone)
";

/// `kvs group`: the keys that start a run, and the values cut where a run starts.
const GROUP: &str = "
    let kv = input transpose in
    let t = (kv.0, kv.1) zip sort_by transpose in
    let starts = t.2 adjacent in
    ((starts, t.0) zip filter map (x -> x clone), (starts, t.1) zip cut) zip
";

/// `kvs hash_group`: `group` by hashing. Each row's `(key, value)` pairs, grouped by key: the groups
/// in the order of their keys' hashes, not of the keys, and each key a reference into the row's keys
/// (`clone` it to copy it out). Sorting the 64-bit hashes is much cheaper than sorting keys such as
/// strings. The groups are exact: a group of equal hashes holds one key unless two keys share a hash,
/// and its keys then change inside it. A row where that happens is grouped by sorting the keys
/// themselves.
const HASH_GROUP: &str = "
    let (k, v) = input transpose in
    let refs = k in
    let (_, kvs, runs) = (k map (x -> x hash), (refs, v) zip) zip sort_by transpose in
    let starts = runs adjacent in
    let changes = kvs map ((r, _) -> r) adjacent in
    (((kvs, starts), (refs, v)), (changes, starts) ne) branch 2 match (
        0 (((kvs, starts), _) ->
            ((starts, kvs map ((r, _) -> r)) zip filter, (starts, kvs map ((_, x) -> x)) zip cut) zip),
        1 ((_, (refs, v)) ->
            let (keys, kvs, runs) = (refs, (refs, v) zip) zip sort_by transpose in
            let starts = runs adjacent in
            ((starts, keys) zip filter, (starts, kvs map ((_, x) -> x)) zip cut) zip))
";

/// `(ranges, list) slices`: each `(lo, hi)` range of row r becomes the sub-list `list[r][lo..hi)`.
/// The ranges become nested position lists, and `gather` keeps their structure. A range with
/// `lo >= hi` is empty; a position past the row reads the zero of its shape.
const SLICES: &str = "
    (input.0 map (r -> r range), input.1) gather
";

/// `xs head`: the first element, `(0, xs) get`. An empty row reads the zero of the element's shape,
/// as `get` does.
const HEAD: &str = "
    (0, input) get
";

/// What a program may name without defining it, as it names `input`: words the host binds, which
/// `call` reaches, and enums declared once for every program parsed in the scope. Both resolve at
/// parse and erase, so a program parsed in a scope is the graph it would be had it written the
/// declarations and the words' graphs itself.
///
/// Names from the host are read as names in a program are (see [`ident`]): any spelling with the
/// same NFC finds the name, and the names handed back are in NFC.
#[derive(Clone, Default)]
pub struct Scope {
    words: HashMap<String, Graph<NumOp>>,
    enums: Enums,
}

impl Scope {
    /// Bind `name` to `graph`: `x call name` grafts `graph`, its input `x`. A host kernel is the
    /// graph of one `NumOp::Host` node over the input.
    pub fn word(&mut self, name: &str, graph: Graph<NumOp>) -> Result<(), String> {
        let name = whole(name).ok_or_else(|| format!("'{name}' is not a name `call` can reach"))?;
        if self.words.contains_key(name.as_ref()) {
            return Err(format!("duplicate word '{name}'"));
        }
        self.words.insert(name.into_owned(), graph);
        Ok(())
    }

    /// Declare an enum (`enum Name = V0 shape? | …`), alias (`type Name = shape`) or struct
    /// (`struct Name = { f: shape, … }`) for every program parsed in this scope, without the `in`. Type names are unique across the scope and every
    /// program parsed in it, as within one program; a variant name two enums share is written
    /// `Foo::Bar` where it is used. On an error the scope is unchanged.
    pub fn declare(&mut self, src: &str) -> Result<(), String> {
        let mut p = P::new(src, self)?;
        p.whole(P::declaration)?;
        let P { enums, .. } = p;
        self.enums = enums;
        Ok(())
    }

    /// The tag of a variant, and its enum, resolved as a program resolves them: `Bar`, which one
    /// enum declares, or `Foo::Bar`.
    pub fn variant(&self, name: &str) -> Result<(usize, &str), String> {
        let read = |name| whole(name).ok_or_else(|| format!("'{name}' is not a name"));
        match name.split_once("::") {
            Some((e, v)) => self.enums.tag(Some(&read(e)?), &read(v)?),
            None => self.enums.tag(None, &read(name)?),
        }
    }

    /// Enum `name`'s variants and their payload shapes (`None` where a variant declares none), in
    /// tag order.
    pub fn variants(&self, name: &str) -> Option<&[(String, Option<Shape>)]> {
        self.enums.decls.get(whole(name)?.as_ref()).map(Vec::as_slice)
    }

    /// Struct `name`'s fields and their shapes (`_` where a shape has a hole), in declared order.
    pub fn fields(&self, name: &str) -> Option<Vec<(&str, &Pattern)>> {
        self.enums.structs.get(whole(name)?.as_ref()).map(|fs| fs.iter().map(|(f, p, _)| (f.as_str(), p)).collect())
    }
}

/// parse an ML-flavoured expression into a `Graph` (with `input` bound to the root).
pub fn parse_ml(src: &str) -> Result<Graph<NumOp>, String> {
    parse_ml_in(src, &Scope::default())
}

/// `parse_ml` in `scope`: the program may `call` its words and use its enums.
pub fn parse_ml_in(src: &str, scope: &Scope) -> Result<Graph<NumOp>, String> {
    let mut p = P::new(src, scope)?;
    let e = p.whole(P::expr)?;
    let mut b = Builder::default();
    let input = b.input();
    let mut env = Env::new();
    env.insert("input".to_string(), input);
    env.insert(ROOT.to_string(), input);
    let out = lower(&e, &env, &mut b)?;
    Ok(b.finish(out))
}

#[cfg(test)]
mod source_positions {
    use super::*;

    #[test]
    fn indexed_positions_match_character_offsets() {
        for src in ["let x = 1 in x", "# π\nlet x = 1 in\n  x", "\n\ninput\n"] {
            let scope = Scope::default();
            let parser = P::new(src, &scope).unwrap();
            let chars: Vec<_> = src.chars().collect();
            for k in 0..=parser.toks.len() {
                let offset = parser.starts.get(k).copied().unwrap_or(chars.len());
                assert_eq!(parser.at(k), position(&chars, offset));
            }
        }
    }
}
