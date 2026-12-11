def _quoted_end(sql: str, index: int) -> int:
    quote = sql[index]
    raw = (
        quote != "`"
        and index > 0
        and sql[index - 1] in "rR"
        and (index == 1 or not (sql[index - 2].isalnum() or sql[index - 2] == "_"))
    )
    index += 1
    while index < len(sql):
        if sql[index] == "\\" and quote != "`" and not raw:
            index += 2
        elif sql[index] == quote:
            index += 1
            if not raw and index < len(sql) and sql[index] == quote:
                index += 1
            else:
                return index
        else:
            index += 1
    return len(sql)


def _block_comment_end(sql: str, index: int) -> int | None:
    hint = sql.startswith("/*+", index)
    depth = 1
    index += 2
    while index < len(sql):
        if hint and depth == 1 and sql[index] in "'\"`":
            index = _quoted_end(sql, index)
        elif hint and depth == 1 and sql.startswith("--", index):
            while index < len(sql) and sql[index] not in "\r\n":
                index += 1
        elif sql.startswith("/*", index) and not sql.startswith("/*+", index):
            depth += 1
            index += 2
        elif sql.startswith("*/", index):
            depth -= 1
            index += 2
            if depth == 0:
                return index
        else:
            index += 1
    return None


def strip_block_comments(sql: str) -> str:
    """Remove ordinary block comments without changing SQL hints or quoted tokens."""
    parts: list[str] = []
    start = index = 0
    while index < len(sql):
        if sql[index] in "'\"`":
            index = _quoted_end(sql, index)
        elif sql.startswith("--", index):
            while index < len(sql) and sql[index] not in "\r\n":
                index += 1
        elif sql.startswith("/*", index):
            end = _block_comment_end(sql, index)
            if end is None:
                break
            if sql.startswith("/*+", index):
                index = end
                continue
            before = index
            while before > start and sql[before - 1].isspace():
                before -= 1
            parts.extend((sql[start:before], "\n"))
            index = end
            while index < len(sql) and sql[index].isspace():
                index += 1
            start = index
        else:
            index += 1
    parts.append(sql[start:])
    return "".join(parts).strip()
