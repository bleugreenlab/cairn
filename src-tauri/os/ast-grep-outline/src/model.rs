use std::borrow::Cow;
use std::ops::Range;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SymbolType {
    File,
    Module,
    Namespace,
    Package,
    Class,
    Method,
    Property,
    Field,
    Constructor,
    Enum,
    Interface,
    Function,
    Variable,
    Constant,
    String,
    Number,
    Boolean,
    Array,
    Object,
    Key,
    Null,
    EnumMember,
    Struct,
    Event,
    Operator,
    TypeParameter,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum EntryRole {
    Item,
    Member,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SourcePosition {
    pub line: usize,
    pub column: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SourceRange {
    pub byte_offset: Range<usize>,
    pub start: SourcePosition,
    pub end: SourcePosition,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OutlineEntry<'a> {
    pub role: EntryRole,
    pub symbol_type: SymbolType,
    pub name: Cow<'a, str>,
    pub range: SourceRange,
    pub signature: Cow<'a, str>,
    pub ast_kind: Cow<'a, str>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OutlineItem<'a> {
    #[serde(flatten)]
    pub entry: OutlineEntry<'a>,
    pub is_import: bool,
    pub is_exported: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub members: Vec<OutlineMember<'a>>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OutlineMember<'a> {
    #[serde(flatten)]
    pub entry: OutlineEntry<'a>,
    pub is_public: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(value: &'static str) -> Cow<'static, str> {
        Cow::Borrowed(value)
    }

    fn test_range() -> SourceRange {
        SourceRange {
            byte_offset: 0..12,
            start: SourcePosition { line: 0, column: 0 },
            end: SourcePosition {
                line: 0,
                column: 12,
            },
        }
    }

    fn entry(
        role: EntryRole,
        symbol_type: SymbolType,
        name: &'static str,
        signature: &'static str,
        ast_kind: &'static str,
    ) -> OutlineEntry<'static> {
        OutlineEntry {
            role,
            symbol_type,
            name: text(name),
            range: test_range(),
            signature: text(signature),
            ast_kind: text(ast_kind),
        }
    }

    fn item(
        symbol_type: SymbolType,
        name: &'static str,
        signature: &'static str,
        ast_kind: &'static str,
    ) -> OutlineItem<'static> {
        OutlineItem {
            entry: entry(EntryRole::Item, symbol_type, name, signature, ast_kind),
            is_import: false,
            is_exported: false,
            members: vec![],
        }
    }

    fn member(
        symbol_type: SymbolType,
        name: &'static str,
        signature: &'static str,
        ast_kind: &'static str,
    ) -> OutlineMember<'static> {
        OutlineMember {
            entry: entry(EntryRole::Member, symbol_type, name, signature, ast_kind),
            is_public: false,
        }
    }

    #[test]
    fn serializes_and_deserializes_outline_contract() {
        let mut item = item(
            SymbolType::Class,
            "Parser",
            "export class Parser {",
            "class_declaration",
        );
        item.is_exported = true;
        item.members = vec![member(
            SymbolType::Method,
            "parse",
            "parse(input: string) {",
            "method_definition",
        )];

        let json = serde_json::to_value(&item).expect("outline item should serialize");

        assert_eq!(json["role"], "item");
        assert_eq!(json["symbolType"], "class");
        assert_eq!(json["name"], "Parser");
        assert_eq!(json["isImport"], false);
        assert_eq!(json["isExported"], true);
        assert_eq!(json["members"][0]["role"], "member");
        assert_eq!(json["members"][0]["symbolType"], "method");
    }
}
