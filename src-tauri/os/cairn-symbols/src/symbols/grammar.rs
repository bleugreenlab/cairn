use ast_grep_language::SupportLang;

pub(crate) struct LangSpec {
    decls: &'static [&'static str],
    calls: &'static [&'static str],
    callee_fields: &'static [&'static str],
}

impl LangSpec {
    pub(crate) fn is_decl(&self, kind: &str) -> bool {
        self.decls.contains(&kind)
    }

    pub(crate) fn is_call(&self, kind: &str) -> bool {
        self.calls.contains(&kind)
    }

    pub(crate) fn callee_fields(&self) -> &'static [&'static str] {
        self.callee_fields
    }
}

const RUST: LangSpec = LangSpec {
    decls: &[
        "function_item",
        "function_signature_item",
        "struct_item",
        "enum_item",
        "union_item",
        "trait_item",
        "type_item",
        "const_item",
        "static_item",
        "mod_item",
        "macro_definition",
    ],
    calls: &["call_expression", "macro_invocation"],
    callee_fields: &["function", "macro"],
};

const TS: LangSpec = LangSpec {
    decls: &[
        "function_declaration",
        "generator_function_declaration",
        "class_declaration",
        "abstract_class_declaration",
        "interface_declaration",
        "enum_declaration",
        "type_alias_declaration",
        "method_definition",
        "public_field_definition",
        "variable_declarator",
    ],
    calls: &["call_expression"],
    callee_fields: &["function"],
};

const JS: LangSpec = LangSpec {
    decls: &[
        "function_declaration",
        "generator_function_declaration",
        "class_declaration",
        "method_definition",
        "field_definition",
        "variable_declarator",
    ],
    calls: &["call_expression"],
    callee_fields: &["function"],
};

const PYTHON: LangSpec = LangSpec {
    decls: &["function_definition", "class_definition"],
    calls: &["call"],
    callee_fields: &["function"],
};

const GO: LangSpec = LangSpec {
    decls: &["function_declaration", "method_declaration", "type_spec"],
    calls: &["call_expression"],
    callee_fields: &["function"],
};

const EMPTY: LangSpec = LangSpec {
    decls: &[],
    calls: &[],
    callee_fields: &["function"],
};

pub(crate) fn spec(lang: SupportLang) -> &'static LangSpec {
    match lang {
        SupportLang::Rust => &RUST,
        SupportLang::TypeScript | SupportLang::Tsx => &TS,
        SupportLang::JavaScript => &JS,
        SupportLang::Python => &PYTHON,
        SupportLang::Go => &GO,
        _ => &EMPTY,
    }
}
