"""Error classes"""

from typing import Any, KeysView, List, Sequence, Union

import pandas as pd

import conf.config as conf


class SqlGetError(Exception):
    """exception class"""

    def __init__(
        self, col: set[str] | list[str], all_cols: set[str] | list[str], *args: object
    ) -> None:
        self.message = f"Not correct get='{col}' argument."
        self.message += f"possible options: {all_cols}"
        super().__init__(*args)

    def __str__(self) -> str:
        return f"SQL get error: {self.message}"


class PrepareTabError(Exception):
    """exception class"""

    def __init__(
        self,
        tab: str,
        file: str,
        missing_cols: list[str],
        *args: object,
    ) -> None:
        self.tab = tab
        self.message = f"File {file} \n"
        self.message += f"does not have all necessary columns in table {tab}.\n"
        self.message += f"Missing columns: {str(missing_cols)}\n"
        self.message += "Did you specify correct file format?\n"
        self.message += f"Not importing to table {tab}."
        super().__init__(*args)

    def __str__(self) -> str:
        return f"Write {self.tab} error: {self.message}"


class SqlTabError(Exception):
    """exception class"""

    def __init__(
        self,
        tab: str,
        tabs: Union[KeysView[str], List[str]],
        *args: object,
    ) -> None:
        self.message = f"Table '{tab}' is missing or corrupted.\n"
        self.message += f"Available tables are {str(tabs)}"
        super().__init__(*args)

    def __str__(self) -> str:
        return f"SQL table error: {self.message}"


class CheckDirError(Exception):
    """exception class"""

    def __init__(
        self,
        directory: str,
        *args: object,
        file: str = "",
        project: str = "",
        scan_dir: str = "",
    ) -> None:
        if not project:
            self.message = (
                f"'{directory}' is not existing, "
                + f"or no '{scan_dir}' folder in '{directory}' directory"
            )
        else:
            self.message = (
                f"For project '{project}', "
                + f"file '{file}' is missing or corrupted,\n"
        )# fmt: skip
        super().__init__(*args)

    def __str__(self) -> str:
        return f"Check directory error: {self.message}"


class SqlCheckError(Exception):
    """exception class"""

    def __init__(
        self,
        db_file: str,
        tab: str,
        *args: object,
        foreign=False,
        unique=False,
    ) -> None:
        self.message = (
            "Wrong DB scheme in file '"
            + db_file
            + "' or wrong sqlite file.\n"
            + "Problem with table '"
            + tab
            + "'."
        )
        if foreign:
            self.message += " FOREIGN key not DEFERRED."
        if unique:
            self.message += " UNIQUE key not defined."
        if (
            tab in ["MANUFACTURER", "ALTERNATIVE_MANUFACTURER", "audite", "LOG"]
            or foreign
            or unique
        ):
            self.message += (
                "\nConsider upgrading DB file with 'inv admin --sql_upgrade'"
            )
        super().__init__(*args)

    def __str__(self) -> str:
        return f"SQL check error: {self.message}"


class SqlColnamesChangeError(Exception):
    """when upgrading new colnames not aligned with old one"""

    def __init__(
        self,
        tab: str,
        new_cols: Union[List[str], set[str], None] = None,
        old_cols: Union[List[str], set[str], None] = None,
        ref_cols: Union[List[str], set[str], None] = None,
        ref_tabs: Union[List[str], set[str], None] = None,
    ) -> None:
        if new_cols:
            self.message = f"For table '{tab}'\n"
            self.message += f"new column names: '{new_cols}'\n"
            self.message += f"and old column names: '{old_cols}'\n"
            self.message += "do not match."
        else:
            self.message = f"Other tabs: '{ref_tabs}' reference columns "
            self.message += f"'{ref_cols}' which were removed form '{tab}'\n"
        self.message += "Aborting upgrade.\n"
        self.message += "Align column names manually (i.e. with sqlitebrowser)."

    def __str__(self) -> str:
        return f"SQL upgrade error: {self.message}"


class VimdiffSelError(Exception):
    """exception class"""

    def __init__(
        self,
        *args: object,
        select=pd.DataFrame(),
        interact: bool = False,
        user_inerrupt=False,
    ) -> None:
        if user_inerrupt:
            self.message = "Interupted by user. Changes discarded."
        else:
            self.message = "Do not remove or add rows.\n"
            self.message += select.to_string(max_colwidth=40)
        self.interact = interact
        super().__init__(*args)

    def __str__(self) -> str:
        return f"Vimdiff selection error: \n{self.message}"


class SqlCreateError(Exception):
    """exception class"""

    def __init__(self, sql_scheme: str, *args: object) -> None:
        self.message = f"DB not created. Possibly '{sql_scheme}' file corupted."
        super().__init__(*args)

    def __str__(self) -> str:
        return f"SQL create error: {self.message}"


class ScanDirPermissionError(Exception):
    """exception class"""

    def __init__(self, directory: str, *args: object) -> None:
        self.message = f"you don't have permission to '{directory}'"
        super().__init__(*args)

    def __str__(self) -> str:
        return f"Permission error: {self.message}"


class WriteJsonError(Exception):
    """exception class"""

    def __init__(self, file: str, *args: object) -> None:
        self.message = f"JSON fil '{file}' is missing or data corrupted."
        super().__init__(*args)

    def __str__(self) -> str:
        return f"JSON write error: {self.message}"


class ReadJsonError(Exception):
    """exception class"""

    def __init__(self, json_file: str, *args: object, type_val: str = "") -> None:
        self.message = f"JSON file '{json_file}' is missing or corrupted.\n"
        if type_val is not None:
            self.message += f"Expected '{type_val}' as values"
        super().__init__(*args)

    def __str__(self) -> str:
        return f"JSON read error: {self.message}"


class SqlSchemeError(Exception):
    """SQL scheme wrong format in json file"""

    def __init__(self, tab: str, key: str, expected: str, *args: object) -> None:
        self.message = f"wrong '{tab}' definition"
        if key:
            self.message += f", in keyword: '{key}'"
        self.message += f", expected: '{expected}'"
        super().__init__(*args)

    def __str__(self) -> str:
        return f"SQL scheme format error: {self.message}. Check {conf.SQL_SCHEME} file."


class SqlExecuteError(Exception):
    """exception class"""

    def __init__(
        self,
        err: object,
        cmd: str,
        *args: object,
        params: Sequence[str | tuple[Any, ...] | list[str]] | None = None,
    ) -> None:
        self.message = str(err) + " on cmd:\n" + cmd[0:100]
        if len(cmd) > 100:
            self.message += "[...]"
        if params is not None and params != []:
            self.message += f" with params: {params}"
        super().__init__(*args)

    def __str__(self) -> str:
        return f"SQL execution error: {self.message}"


class SqlGetOperationError(Exception):
    """exception class"""

    def __init__(self, col: str, oper: str, *args: object) -> None:
        self.message = f"Not valid operation: '{oper}' for column '{col}'"
        super().__init__(*args)

    def __str__(self) -> str:
        return f"SQL GetOperation error: {self.message}"


class AmbigousMatchError(Exception):
    """exception class"""

    def __init__(self, cmd: str, *args: object, matches: list[str]) -> None:
        self.message = f"Ambiguous abbreviation '{cmd}', match: {matches}."
        super().__init__(*args)

    def __str__(self) -> str:
        return f"match error: {self.message}"


class NoMatchError(Exception):
    """exception class"""

    def __init__(self, cmd: str, *args: object) -> None:
        self.message = f"No match found for abbreviation '{cmd}'."
        super().__init__(*args)

    def __str__(self) -> str:
        return f"match error: {self.message}"
