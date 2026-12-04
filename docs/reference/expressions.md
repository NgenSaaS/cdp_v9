# Expression reference

Expressions appear in three places in a pipeline:

```yaml
transformations:
  # Keep rows where the condition is true. Null counts as false, like SQL WHERE.
  - type: filter
    expression: "country in ('IN', 'LK') and amount >= 50 and email is not null"

  # Add or replace columns; every other input column passes through.
  # Expressions read the input row, not columns derived in the same step.
  - type: derive
    fields:
      full_name: "initcap(trim(first_name)) || ' ' || initcap(trim(last_name))"
      band: "case when cast(amount as decimal(12,2)) > 1000 then 'high' else 'standard' end"
      joined_on: "to_date(joined, '%d/%m/%Y')"

  # Choose the output columns; a value is a column name or an expression.
  - type: project
    mapping:
      id: employee_id
      email_hash: { expression: "sha256(lower(trim(email)))" }
```

Syntax errors stop planning (`PLAT-EXPR-001`, with the character position). Type errors stop the run on the first batch, before anything is written (`PLAT-EXPR-002`). Errors on individual rows, such as division by zero or text that is not a number, fail the run (`PLAT-EXEC-003`). These messages name the row, never the value.

## Syntax

| Form | Example |
| --- | --- |
| Column | `amount`, `` `first name` `` (backticks for spaces), `$amount` (older form) |
| Text | `'it''s'` (`''` is a quote); `"double quotes"` are text too |
| Number | `42`, `-7`, `3.14`, `1.5e3` |
| Boolean and null | `true`, `false`, `null` |
| Arithmetic | `+ - * / %`; `/` always returns a float; use `div(a, b)` for whole numbers |
| Text concatenation | `a \|\| b`; null if either side is null (use `concat` to skip nulls) |
| Comparison | `= == != <> < <= > >=` |
| Logic | `and`, `or`, `not` with SQL three-valued logic |
| Membership and range | `x in (1, 2)`, `x not in ('a')`, `x between 1 and 10` |
| Pattern | `name like 'A%'` (`%` any run, `_` one character, `\` escapes) |
| Null test | `x is null`, `x is not null` |
| Condition | `case when c then v [when ...] [else v] end`, `case x when 1 then 'one' end` |
| Conversion | `cast(x as integer)`; `try_cast(x as date)` gives null instead of failing |

Precedence, from lowest: `or`, `and`, `not`, comparisons, `||`, `+ -`, `* / %`, unary `-`. Keywords and function names are not case-sensitive.

## Types and conversions

Cast targets: `string`, `integer`, `float`, `boolean`, `date`, `timestamp` (no zone), `timestamptz` (UTC), `json`, `decimal(p,s)` with precision up to 38.

CSV columns arrive as text. When text meets a typed value, it converts to that type, so `amount >= 50` compares numbers and `joined < '2024-01-01'` compares dates. Text meeting an integer reads as a float, so `'120.50' >= 50` works. Functions do not convert text for you: `round(cast(amount as decimal(12,2)), 1)`.

- **Decimals stay exact** through `+ - * %`, `round`, `trunc`, `abs`, `ceil` and `floor`. Mixing a decimal with a float gives a float.
- **Dates and timestamps:** adding or subtracting an integer moves a date or timestamp by whole days.
- **Time zones:** zoned timestamps are instants. `hour`, `date_trunc`, `format_date` and the other date functions use the timestamp's own zone, for example `Asia/Kolkata`.
- **Conversion rules:**

  | Conversion | Rule |
  | --- | --- |
  | float to integer | rounds half away from zero |
  | text to boolean | accepts true/false, t/f, yes/no, y/n and 1/0 |
  | text to timestamp | accepts RFC 3339; `YYYY-MM-DD[ HH:MM[:SS[.f]]]` is taken as UTC |

## Functions

Unless the Nulls column says otherwise, a function returns null when any argument is null. `[x]` marks an optional argument and `...` a repeated one.

| Function | Arguments | Returns | Nulls | Description |
| --- | --- | --- | --- | --- |
| `concat` | any, ... | text | null arguments are skipped; all null gives an empty string | Joins values as text. |
| `concat_ws` | text, any, ... | text | a null separator gives null; null values are skipped | Joins values with a separator. |
| `contains` | text, text | boolean | null when any argument is null | Whether the text contains the substring. |
| `ends_with` | text, text | boolean | null when any argument is null | Whether the text ends with the suffix. |
| `initcap` | text | text | null when any argument is null | Capitalises the first letter of each word. |
| `left` | text, integer | text | null when any argument is null | The first n characters. |
| `length` | text | integer | null when any argument is null | Number of characters. |
| `lower` | text | text | null when any argument is null | Lower-cases text. |
| `lpad` | text, integer, [text] | text | null when any argument is null | Pads on the left to n characters (default fill is a space). |
| `ltrim` | text | text | null when any argument is null | Removes leading whitespace. |
| `regexp_extract` | text, text, [integer] | text | null when any argument is null | The first match of a pattern, or of group n; null when nothing matches. |
| `regexp_like` | text, text | boolean | null when any argument is null | Whether the text matches a regular expression. |
| `regexp_replace` | text, text, text | text | null when any argument is null | Replaces every match of a pattern ($1 refers to groups). |
| `replace` | text, text, text | text | null when any argument is null | Replaces every occurrence of a substring. |
| `reverse` | text | text | null when any argument is null | Reverses the characters. |
| `right` | text, integer | text | null when any argument is null | The last n characters. |
| `rpad` | text, integer, [text] | text | null when any argument is null | Pads on the right to n characters (default fill is a space). |
| `rtrim` | text | text | null when any argument is null | Removes trailing whitespace. |
| `split_part` | text, text, integer | text | null when any argument is null | The nth field (from 1) after splitting on a delimiter; empty when out of range. |
| `starts_with` | text, text | boolean | null when any argument is null | Whether the text starts with the prefix. |
| `substr` | text, integer, [integer] | text | null when any argument is null | Characters from position (from 1), optionally limited to a length. |
| `trim` | text | text | null when any argument is null | Removes leading and trailing whitespace. |
| `upper` | text | text | null when any argument is null | Upper-cases text. |
| `abs` | number | type of argument 1 | null when any argument is null | Absolute value. |
| `ceil` | number | type of argument 1 | null when any argument is null | Smallest whole number not below the value. |
| `div` | integer, integer | integer | null when any argument is null | Integer division, truncated toward zero; division by zero is an error. |
| `exp` | number | float | null when any argument is null | e raised to the value. |
| `floor` | number | type of argument 1 | null when any argument is null | Largest whole number not above the value. |
| `ln` | number | float | null when any argument is null | Natural logarithm; non-positive input is an error. |
| `log10` | number | float | null when any argument is null | Base-10 logarithm; non-positive input is an error. |
| `mod` | number, number | common type of the arguments | null when any argument is null | Remainder with the sign of the dividend; modulo zero is an error. |
| `power` | number, number | float | null when any argument is null | Base raised to the exponent. |
| `round` | number, [integer] | type of argument 1 | null when any argument is null | Rounds half away from zero to n decimal places (default 0); decimals keep their scale. |
| `sign` | number | integer | null when any argument is null | -1, 0 or 1. |
| `sqrt` | number | float | null when any argument is null | Square root; negative input is an error. |
| `trunc` | number, [integer] | type of argument 1 | null when any argument is null | Truncates toward zero to n decimal places (default 0). |
| `coalesce` | any, ... | common type of the arguments | null only when every argument is null | The first non-null argument. |
| `greatest` | any, ... | common type of the arguments | null arguments are ignored; null only when every argument is null | The largest argument. |
| `if` | boolean, any, any | common type of arguments 2+ | a null condition counts as false | The second argument when the condition is true, else the third. |
| `ifnull` | any, any | common type of the arguments | null only when both arguments are null | The first argument, or the second when the first is null. |
| `least` | any, ... | common type of the arguments | null arguments are ignored; null only when every argument is null | The smallest argument. |
| `nullif` | any, any | type of argument 1 | a null first argument gives null; a null second argument gives the first | Null when both arguments are equal, else the first. |
| `current_date` |  | date | never null | Today's date in UTC. Changes between runs. |
| `date_add` | date/timestamp, integer, [text] | type of argument 1 | null when any argument is null | Adds n units (day by default; also year, month, week, hour, minute, second). |
| `date_diff` | text, date/timestamp, date/timestamp | integer | null when any argument is null | Whole units from the second argument to the third (year, month, week, day, hour, minute, second). |
| `date_trunc` | text, date/timestamp | type of argument 2 | null when any argument is null | Truncates to the start of a unit (year, quarter, month, week, day, hour, minute, second). |
| `day` | date/timestamp | integer | null when any argument is null | Day of the month, 1-31. |
| `day_of_week` | date/timestamp | integer | null when any argument is null | ISO day of week, Monday = 1 to Sunday = 7. |
| `format_date` | date/timestamp, text | text | null when any argument is null | Formats a date or timestamp with strftime codes such as %d/%m/%Y. |
| `hour` | date/timestamp | integer | null when any argument is null | Hour, 0-23, in the timestamp's own time zone. |
| `minute` | date/timestamp | integer | null when any argument is null | Minute, 0-59. |
| `month` | date/timestamp | integer | null when any argument is null | Month, 1-12. |
| `now` |  | timestamp (UTC) | never null | The current UTC timestamp, fixed for the whole run. Changes between runs. |
| `second` | date/timestamp | integer | null when any argument is null | Second, 0-59. |
| `to_date` | text, [text] | date | null when any argument is null | Parses text as a date (ISO by default, or a strftime format); unparseable text is an error. |
| `to_timestamp` | text, [text] | timestamp (UTC) | null when any argument is null | Parses text as a UTC timestamp; an explicit offset is converted to UTC, text without one is taken as UTC. |
| `year` | date/timestamp | integer | null when any argument is null | Year. |
| `md5` | text | text | null when any argument is null | Lower-case hex MD5 of the UTF-8 text (for change detection, not security). |
| `sha256` | text | text | null when any argument is null | Lower-case hex SHA-256 of the UTF-8 text. |
