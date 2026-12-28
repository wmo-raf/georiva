"""The levels of a step asking for them, a row each: its value, its colour and a name (ADR 0066 §24).

A row is three inputs posted under one name each (``levels``, ``levels__color``, ``levels__name``), so the rows
are what the lists hold at one place. Rows are added and removed by ``products.js``.
"""

from __future__ import annotations

import json
import math

from django import forms
from django.utils.translation import gettext as _

from georiva.processing.products import level_styles

COLOR, NAME = "__color", "__name"


class LevelsWidget(forms.Widget):
    template_name = "georivaprocessing/products/_level_rows.html"

    def value_from_datadict(self, data, files, name):
        def posted(key):
            if hasattr(data, "getlist"):
                return data.getlist(key)
            found = data.get(key, [])
            return found if isinstance(found, list) else [found]

        colors, names = posted(f"{name}{COLOR}"), posted(f"{name}{NAME}")
        return [
            {
                "level": str(level).strip(),
                "color": colors[i] if i < len(colors) else "",
                "name": names[i].strip() if i < len(names) else "",
            }
            for i, level in enumerate(posted(name))
        ]

    def value_omitted_from_data(self, data, files, name):
        return name not in data

    def get_context(self, name, value, attrs):
        context = super().get_context(name, value, attrs)
        rows = [dict(row) for row in value or []] or [{"level": "", "color": "", "name": ""}]
        for i, row in enumerate(rows):
            if not level_styles.COLOR.fullmatch(row["color"] or ""):
                row["color"] = level_styles.SHADES[min(i, len(level_styles.SHADES) - 1)]
        context["widget"].update(
            rows=rows,
            color_name=f"{name}{COLOR}",
            name_name=f"{name}{NAME}",
            name_length=level_styles.NAME_LENGTH,
            shades=json.dumps(level_styles.SHADES),
        )
        return context


class LevelsField(forms.Field):
    """Cleans to ``[{"level", "color", "name"}]``, a number each; rows with neither a value nor a name are left out."""

    widget = LevelsWidget

    def clean(self, value):
        rows, wrong, seen = [], [], set()
        for row in value or []:
            text, name = str(row["level"]).strip(), row.get("name") or ""
            if not text and not name:
                continue
            if not text:
                wrong.append(_("Write the value of “%(name)s”.") % {"name": name})
                continue
            try:
                number = float(text)
            except ValueError:
                number = math.nan
            if not math.isfinite(number):
                wrong.append(_("“%(text)s” is not a number: write one in each row.") % {"text": text})
                continue
            if number in seen:
                wrong.append(_("%(level)s is there twice.") % {"level": text})
                continue
            seen.add(number)
            if len(name) > level_styles.NAME_LENGTH:
                wrong.append(_("“%(name)s” is too long for a name.") % {"name": name})
                continue
            color = row.get("color") or ""
            if color and not level_styles.COLOR.fullmatch(color):
                wrong.append(_("“%(color)s” is not a colour.") % {"color": color})
                continue
            level = int(number) if number.is_integer() else number
            rows.append({"level": level, "color": color.lower(), "name": name})
        if wrong:
            raise forms.ValidationError(wrong)
        if self.required and not rows:
            raise forms.ValidationError(_("Add at least one level."))
        return rows

    def has_changed(self, initial, data):
        return (initial or []) != (data or [])
