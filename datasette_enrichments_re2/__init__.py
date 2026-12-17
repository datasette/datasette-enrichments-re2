from __future__ import annotations

import json
from itertools import islice
from typing import TYPE_CHECKING

import re2
import sqlite_utils
from datasette import hookimpl
from datasette_enrichments import Enrichment
from wtforms import Form, SelectField, StringField, TextAreaField
from wtforms.validators import DataRequired, ValidationError

if TYPE_CHECKING:
    from datasette.database import Database


@hookimpl
def register_enrichments(datasette):
    return [Re2Enrichment()]


def _compile(pattern, mode):
    options = re2.Options()
    options.log_errors = False
    try:
        regex = re2.compile(pattern, options=options)
    except re2.error as ex:
        message = ex.args[0]
        if isinstance(message, bytes):
            message = message.decode("utf-8", "replace")
        raise ValueError(f"Invalid regular expression: {message}") from ex
    if mode == "single" and not regex.groups:
        raise ValueError(
            "Add a capture group. Put parentheses around the part to extract, e.g. (abc)."
        )
    if mode == "multi" and not regex.groupindex:
        raise ValueError("Regular expression must contain named capture groups.")
    return regex


def _values(regex, config, text, output):
    """Return the column updates and match count without scanning the text twice."""
    mode = config["mode"]
    if mode == "replace":
        result, count = regex.subn(config["replacement"], text)
        return {output: result}, count
    if mode == "json":
        if regex.groupindex:
            matches = [match.groupdict() for match in regex.finditer(text)]
        else:
            matches = regex.findall(text)
        return ({output: json.dumps(matches)} if matches else {}), len(matches)
    match = regex.search(text)
    if match is None:
        return {}, 0
    values = match.groupdict() if mode == "multi" else {output: match.group(1)}
    return values, 1


def _clip(text):
    return str(text[:32]).replace("\n", " ").replace("\r", " ") + (
        "…" if len(text) > 32 else ""
    )


def _outcome(mode, values, count, text):
    if mode == "replace":
        column = _clip(next(iter(values)))
        if not count:
            return f"No match, original text saved in {column}"
        return f"{count} replacement{'s' if count != 1 else ''} in {column}"
    if not count:
        return "No match"
    if mode == "json":
        return f"Saved {count} match{'es' if count != 1 else ''} in {_clip(next(iter(values)))}"

    captures = []
    for column, value in islice(values.items(), 2):
        if value is None:
            result = "NULL"
        elif value == text:
            result = "(entire input)"
        else:
            result = _clip(value) or '""'
        captures.append(f"{_clip(column)} = {result}")
    return "Captured " + ", ".join(captures) + ("…" if len(values) > 2 else "")


class Re2Enrichment(Enrichment):
    name = "Regular expressions"
    slug = "re2"
    description = "Run search-and-replace or extract data into new columns using regular expressions"

    agent_docs = (
        "For mode=single, set single_column and include a capture group in regex. "
        "Only the first group is saved. For example, ^([A-Za-z]+) extracts TID from TID-001. "
        "For mode=multi, use named capture groups such as ^(?P<prefix>[A-Za-z]+)-(?P<code>[0-9]+)$. "
        "Each group name becomes an output column."
    )

    async def get_config_form(self, db: Database, table: str):
        columns = await db.table_columns(table)

        class ConfigForm(Form):
            source_column = SelectField(
                "Source column",
                choices=[(column, column) for column in columns],
                validators=[DataRequired(message="A column is required.")],
            )
            mode = SelectField(
                "Capture mode",
                choices=[
                    ("replace", "Search and replace "),
                    ("single", "Store first match in a single column"),
                    ("json", "Store all matches as JSON in a single column"),
                    ("multi", "Use named capture groups and store in multiple columns"),
                ],
                validators=[DataRequired(message="A mode is required.")],
            )
            regex = TextAreaField(
                "Regular expression",
                render_kw={
                    "placeholder": "Use (?P<name>pattern) for named capture groups"
                },
                validators=[DataRequired(message="A regular expression is required.")],
            )
            replacement = StringField(
                "Replacement",
                render_kw={
                    "placeholder": "Use \\1 to refer to first match, \\g<name> for named groups"
                },
            )
            single_column = StringField("Output column")

            # Custom validator, single_column must be set if choice is single
            def validate_single_column(form, field):
                if form.mode.data in ("single", "json") and not field.data:
                    raise ValidationError("A single output column is required.")

            def validate_regex(form, field):
                try:
                    _compile(field.data, form.mode.data)
                except ValueError as ex:
                    raise ValidationError(str(ex)) from ex

            # if mode is "replace" confirm replacement is set
            def validate_replacement(form, field):
                if form.mode.data == "replace" and not field.data:
                    raise ValidationError("A replacement is required.")

        return ConfigForm

    async def preview_batch(self, rows, config):
        from datasette_enrichments import Preview

        pattern = config.get("regex")
        mode = config.get("mode")
        source = config.get("source_column")
        if not pattern or not mode or not source:
            return None
        if len(pattern) > 1024:
            raise ValueError("Preview supports patterns up to 1,024 characters.")
        regex = _compile(pattern, mode)
        if regex.groups > 16 or regex.programsize > 4096:
            raise ValueError("This pattern is too complex for a live preview.")
        if mode == "replace":
            if not config.get("replacement"):
                return None
            if len(config["replacement"]) > 256:
                raise ValueError("Preview supports replacements up to 256 characters.")

        output = config.get("single_column") or "Result"
        names = list(regex.groupindex) if mode == "multi" else [output]
        preview = Preview(columns=[source, *names], rows=[])
        skipped = 0
        for index, row in enumerate(rows, 1):
            text = row[source]
            values = {}
            if not isinstance(text, str):
                preview.errors[index] = "The source value must be text."
                if isinstance(text, dict):
                    text = "(binary)" if text.get("$base64") else "(non-text)"
            elif len(text) > 4096:
                preview.errors[index] = (
                    "Preview supports up to 4,096 characters per value."
                )
            # Check the match count before building JSON or expanding references.
            elif (
                mode in ("json", "replace")
                and next(islice(regex.finditer(text), 64, None), None) is not None
            ):
                preview.errors[index] = "Preview supports up to 64 matches per value."
            else:
                try:
                    values, _ = _values(regex, config, text, output)
                except (IndexError, ValueError) as ex:
                    raise ValueError(f"Invalid replacement: {ex}") from ex
                if not values:
                    skipped += 1
            preview.rows.append([text, *(values.get(name) for name in names)])
        if skipped:
            preview.summary = (
                f"No match in {skipped} of {len(rows)} rows. Those rows stay unchanged."
            )
        return preview

    async def enrich_batch(
        self,
        db: Database,
        table: str,
        rows: list[dict],
        pks: list[str],
        config: dict,
    ):
        activity = getattr(self, "activity", None)
        regex = _compile(config["regex"], config["mode"])
        source = config["source_column"]
        output = config.get("single_column") or source
        pks = pks or ["rowid"]
        to_update = []
        events = []
        for row in rows:
            values, count = _values(regex, config, row[source], output)
            if activity:
                events.append(
                    (row, _outcome(config["mode"], values, count, row[source]))
                )
            if values:
                to_update.append(([row[pk] for pk in pks], values))

        if to_update:

            def fn(conn):
                db = sqlite_utils.Database(conn)
                for ids, values in to_update:
                    db[table].update(ids, values, alter=True)

            await db.execute_write_fn(fn, block=True)
        for row, message in events:
            activity(row, message)
