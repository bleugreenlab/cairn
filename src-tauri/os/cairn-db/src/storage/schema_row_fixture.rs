use std::path::Path;

fn varint(mut value: u64) -> Vec<u8> {
    assert!(value < 1 << 56);
    let mut groups = vec![(value & 0x7f) as u8];
    value >>= 7;
    while value > 0 {
        groups.push((value & 0x7f) as u8 | 0x80);
        value >>= 7;
    }
    groups.reverse();
    groups
}

fn master_record(kind: &str, name: &str, table: &str, rootpage: i64, sql: &str) -> Vec<u8> {
    let text_type = |text: &str| varint(13 + 2 * text.len() as u64);
    let mut types = Vec::new();
    let mut body = Vec::new();
    for text in [kind, name, table] {
        types.extend(text_type(text));
        body.extend(text.as_bytes());
    }
    if rootpage == 0 {
        types.push(8);
    } else {
        types.push(6);
        body.extend(rootpage.to_be_bytes());
    }
    types.extend(text_type(sql));
    body.extend(sql.as_bytes());
    let mut header_len = types.len() + 1;
    while varint(header_len as u64).len() + types.len() != header_len {
        header_len = varint(header_len as u64).len() + types.len();
    }
    let mut record = varint(header_len as u64);
    record.extend(types);
    record.extend(body);
    record
}

// WHY: the pinned engine refuses DML on sqlite_master and has no writable_schema, so
// the row is written into page 1 directly.
pub(super) fn append_master_row(path: &Path, rowid: i64, row: (&str, &str, &str, i64, &str)) {
    let (kind, name, table, rootpage, sql) = row;
    let mut file = std::fs::read(path).unwrap();
    let page_size = match u16::from_be_bytes([file[16], file[17]]) {
        1 => 65_536,
        size => size as usize,
    };
    let usable = page_size - file[20] as usize;
    assert_eq!(file[100], 0x0d, "sqlite_master is not a single leaf page");
    let cells = u16::from_be_bytes([file[103], file[104]]) as usize;
    let content = match u16::from_be_bytes([file[105], file[106]]) {
        0 => 65_536,
        start => start as usize,
    };
    let payload = master_record(kind, name, table, rootpage, sql);
    assert!(payload.len() <= usable - 35, "the row would overflow");
    let mut cell = varint(payload.len() as u64);
    cell.extend(varint(rowid as u64));
    cell.extend(payload);
    let start = content - cell.len();
    let pointer = 108 + 2 * cells;
    assert!(start >= pointer + 2, "page 1 has no room for the row");
    file[start..content].copy_from_slice(&cell);
    file[pointer..pointer + 2].copy_from_slice(&(start as u16).to_be_bytes());
    file[103..105].copy_from_slice(&((cells + 1) as u16).to_be_bytes());
    file[105..107].copy_from_slice(&(start as u16).to_be_bytes());
    std::fs::write(path, file).unwrap();
}
