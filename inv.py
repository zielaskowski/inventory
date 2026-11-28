#!/home/mi/docs/prog/python/inventory/.venv/bin/python
"""INVentory management system"""

import argparse
import datetime
import inspect
import sys
from datetime import datetime

import conf.config as conf
from app.abbreviation_parser import AbbreviationParser
from app.admin import admin
from app.common import (
    backup_config,
    list_backups,
    str_to_date_backup,
)
from app.error import SqlCheckError, SqlCreateError
from app.import_dat import bom_import, shop_import, stock_import
from app.message import msg
from app.sql import check
from app.transaction import trans


def _add_bom_import_parser(command_parser):
    """Adds arguments for the 'bom_import' command."""
    cli_import_bom = command_parser.add_parser(
        "bom_import",
        allow_abbrev=True,
        help="Scan xls/csv files and add into BOM table.",
    )
    cli_import_bom.add_argument(
        "-d",
        "--dir",
        default=".",
        help="""Directory to start scanning for files to be imported.
                Scan only in 'BOM' folder (can be change in config.py)""",
        required=False,
    )
    cli_import_bom.add_argument(
        "-f",
        "--file",
        help="""xls/xlsx file to import. Select proper format (can be extended in config.py).
                Will import only files where FILE is within file name. Case sensitive.
                Default: all files.""",
        required=False,
    )
    cli_import_bom.add_argument(
        "-F",
        "--format",
        help=f"format of file to import, possible values: {list(conf.import_format.keys())}.\
                Default is {conf.DEFAULT_IMPORT_FORMAT}",
        required=False,
        default=conf.DEFAULT_IMPORT_FORMAT,  #csv_LCSC
    )
    cli_import_bom.add_argument(
        "-e",
        "--export",
        metavar="PROJECT",
        nargs="+",
        default=None,
        help=f"""Print data from BOM table, you can use abbreviations.
                By default show {conf.BOM_EXPORT_COL} columns.
                See --show_columns to change.
                If --file is given, write to file as csv in --dir folder.
                Use '%%' if you want to export all projects. Use '?'
                (including single quote!) to list available projects.""",
        required=False,
    )
    cli_import_bom.add_argument(
        "--export_columns",
        metavar="COL",
        required=False,
        nargs="+",
        type=str,
        help="""Show columns during export (overwrite default columns).
                See --info for columns description.""",
        default=None,
    )
    cli_import_bom.add_argument(
        "-o",
        "--overwrite",
        action="store_true",
        help="""During import: replace existing project (whole project!).
                If omitted, devices will be added to existing project.""",
        required=False,
    )
    cli_import_bom.add_argument(
        "-r",
        "--reimport",
        action="store_true",
        help="""Import again (and replace, see --overwrite) items in BOM table.
              Replacement is based on file name""",
    )
    cli_import_bom.add_argument(
        "--dont_align_columns",
        action="store_true",
        default=False,
        help="""During import, by default user will be asked if different
                values are imported for other columns (description, category,
                package, etc.) on existing devices. If this option given,
                existing values will be kept (importing data will not change existing devices).""",
        required=False,
    )
    cli_import_bom.add_argument(
        "--info",
        help="""Display info about necessary and acceptable columns for BOM table.""",
        required=False,
        action="store_true",
    )
    cli_import_bom.add_argument(
        "--template",
        help="""Save template file <TEMPLATE>.[xls|csv] with all columns to a file.
                Use --format to select format.
                Default is './template_<format>.[csv,xls]'""",
        required=False,
        nargs="?",
        const="./template",
        default=None,
    )
    cli_import_bom.set_defaults(func=bom_import)


def _add_shop_cart_import_parser(command_parser):
    """Adds arguments for the 'shop_cart_import' command."""
    cli_import_cart = command_parser.add_parser(
        "shop_cart_import",
        allow_abbrev=True,
        help="Scan for xls files and import shopping cart",
    )
    cli_import_cart.add_argument(
        "-d",
        "--dir",
        default=".",
        help="""Directory to start scan with.
                If omitted, current directory is used.
                Scan only in 'BOM' folder (can be change in config.py)""",
        required=False,
    )
    cli_import_cart.add_argument(
        "-f",
        "--file",
        help="""xls/xlsx file to import. Select proper format (can be extended in config.py).
                Will import only files where this FILE is within file name. Case sensitive.""",
        required=False,
    )
    cli_import_cart.add_argument(
        "-F",
        "--format",
        help=f"format of file to import, possible values: {list(conf.import_format.keys())}.\
                Default is {conf.DEFAULT_IMPORT_FORMAT}",
        required=False,
        default=conf.DEFAULT_IMPORT_FORMAT,  # csv_LCSC
    )
    cli_import_cart.add_argument(
        "-e",
        "--export",
        action="store_true",
        default=None,
        help="""Print data from STOCK table, you can use abbreviations.
                If --file is given, write to file as csv in --dir folder.""",
        required=False,
    )
    cli_import_cart.add_argument(
        "--hide_columns",
        metavar="COL",
        required=False,
        nargs="+",
        type=str,
        help="hide columns during export",
        default=None,
    )
    cli_import_cart.add_argument(
        "--dont_align_columns",
        action="store_true",
        default=False,
        help="""During import, by default user will be asked if different
                values are imported for other columns (description, category,
                package, etc.) on existing devices. If this option given,
                existing values will be kept (importing data will not change existing devices).""",
        required=False,
    )
    cli_import_cart.add_argument(
        "--info",
        help="""Display info about necessary and acceptable columns for SHOP table.""",
        required=False,
        action="store_true",
    )
    cli_import_cart.add_argument(
        "--template",
        help="""Save template file <TEMPLATE>.[xls|csv] with all columns to a file.
                Use --format to select format.
                Default is './template_<format>.[csv,xls]'""",
        required=False,
        nargs="?",
        const="./template",
        default=None,
    )
    cli_import_cart.set_defaults(func=shop_import)


def _add_transact_parser(command_parser):
    """Adds arguments for the 'transact' command."""
    cli_transact = command_parser.add_parser(
        "transact",
        allow_abbrev=True,
        help="""Prepare 'shopping list' file for selected projects considering stock,
        if available.""",
    )
    cli_transact.add_argument(
        "-f",
        "--file",
        help="File name to save shopping list (with extension), default is 'shopping_list'",
        required=False,
        default="shopping_list",
    )
    cli_transact.add_argument(
        "-d",
        "--dir",
        default=".",
        help="Directory to save shopping list. If omitted, current directory is used",
        required=False,
    )
    cli_transact.add_argument(
        "-p",
        "--project",
        nargs="+",
        default=["%"],
        help="""Export data from selected PROJECTS, you can use abbreviations.
                Use '%%' if you want to export all projects.
                Use '?' to list available projects. Default is '%%' """,
    )
    cli_transact.add_argument(
        "-q",
        "--qty",
        type=int,
        help="""Multiply 'Order Qty.' by this value. If omitted, no multiplication is done,
                if q=-1 will ask for value for each BOM""",
        required=False,
        default=1,
    )
    cli_transact.add_argument(
        "-s",
        "--dont_split_shop",
        action="store_true",
        default=False,
        help="""Do not split shopping list by supplier, also ignore shop minimum quantity!.
                Split by default.""",
    )
    cli_transact.set_defaults(func=trans)


def _add_stock_parser(command_parser):
    """Adds arguments for the 'stock' command."""
    cli_stock = command_parser.add_parser(
        "stock",
        help="""stock operations: add, remove, display.""",
    )
    cli_stock.add_argument(
        "-d",
        "--dir",
        default=".",
        help="""Directory to start scanning for files to be imported.
                Scan only in 'BOM' folder (can be change in config.py)""",
        required=False,
    )
    cli_stock.add_argument(
        "-f",
        "--file",
        help="""xls/xlsx/csv file to import. Select proper format (can be extended in config.py).
                Will import only files where FILE is within file name. Case sensitive.
                Default: all files.""",
        required=False,
    )
    cli_stock.add_argument(
        "-F",
        "--format",
        help=f"format of file to import, possible values: {list(conf.import_format.keys())}.\
                Default is {conf.DEFAULT_IMPORT_FORMAT}",
        required=False,
        default=conf.DEFAULT_IMPORT_FORMAT,  # csv_LCSC
    )
    cli_stock.add_argument(
        "-o",
        "--overwrite",
        action="store_true",
        help="""During import: replace existing project (whole project!).
                If omitted, devices will be added to existing project.""",
        required=False,
    )
    cli_stock.add_argument(
        "--dont_align_columns",
        action="store_true",
        help="""During import, by default user will be asked if different
                values are imported for other columns (description, category,
                package, etc.) on existing devices. If this option given,
                existing values will be kept (importing data will not change existing devices).""",
        required=False,
    )
    cli_stock.add_argument(
        "-e",
        "--export",
        action="store_true",
        help=f"""Print data from STOCK table. By default {conf.STOCK_EXPORT_COL}
                columns are displayed. Use --export_columns to change.
                If --file is given, write to file as csv in --dir folder.""",
        required=False,
    )
    cli_stock.add_argument(
        "--export_columns",
        metavar="COL",
        required=False,
        nargs="+",
        type=str,
        help="""Show columns during export (overwrite default columns).
                See --info for column description.""",
    )
    cli_stock.add_argument(
        "--add_project",
        metavar="PROJECT",
        nargs="+",
        help="""Commit PROJECTs. Add all devices from selected projects
                to the stock, use --qty option to multiply quantity.
                Use '%%' if you want to commit all projects.
                Use '?' (including single quote!) to list available projects.""",
    )
    cli_stock.add_argument(
        "--use_project",
        metavar="PROJECT",
        nargs="+",
        help="""Remove PROJECTs devices from stock, use --qty option to multiply quantity.
                Use '%%' if you want to remove all projects.
                Use '?' (including single quote!) to list available projects.""",
    )
    cli_stock.add_argument(
        "-q",
        "--qty",
        type=int,
        default=1,
        required=False,
        help="""Quantity used to multiply device qty inside projects when adding
                or removing (using). Default equal to 1.""",
    )
    cli_stock.add_argument(
        "--add_device_id",
        metavar="DEV_ID",
        help="""Add single DEVICE by its ID, usually connects with --add_device_manufacturer.
                See README.md to see how to use with fuzzy search.""",
    )
    cli_stock.add_argument(
        "--add_device_manufacturer",
        metavar="DEV_MAN",
        help="""Add single DEVICE by its MANUFACTURER, usually connects with --add_device_id.
                See README.md to see how to use with fuzzy search.""",
    )
    cli_stock.add_argument(
        "--use_device_id",
        metavar="DEV_ID",
        help="""Remove single DEVICE by its ID, usually connects with --use_device_manufacturer.
                See README.md to see how to use with fuzzy search.""",
    )
    cli_stock.add_argument(
        "--use_device_manufacturer",
        metavar="DEV_MAN",
        help="""Remove single DEVICE by its MANUFACTURER, usually connects with --use_device_id.
                See README.md to see how to use with fuzzy search.""",
    )
    cli_stock.add_argument(
        "--info",
        help="""Display info about necessary and acceptable columns for STOCK table.""",
        action="store_true",
    )
    cli_stock.add_argument(
        "--template",
        help="""Save template file <TEMPLATE>.[xls|csv] with all columns to a file.
                Use --format to select format.
                Default is './template_<format>.[csv,xls]'""",
        required=False,
        nargs="?",
        const="./template",
        default=None,
    )
    cli_stock.add_argument(
        "--fzf",
        help=f"""
        Used by script as input for fuzzy finder. Rather use script itself: {conf.MODULE_PATH}/conf/inv_fzf.sh than this option.
        """,
        action="store_true",
    )
    cli_stock.set_defaults(func=stock_import)


def _add_admin_parser(command_parser):
    """Adds arguments for the 'admin' command."""
    cli_admin = command_parser.add_parser(
        "admin", help="Admin functions. Be responsible."
    )
    admin_group = cli_admin.add_mutually_exclusive_group(required=True)
    admin_group.add_argument(
        "--undo",
        type=int,
        const=9,
        nargs="?",
        metavar="n",
        help="""
        Undo last commands. Will ask for selection how far into history undo (default=9).
        You can provide how many last commands to present for selection""",
    )
    admin_group.add_argument(
        "--sql_upgrade",
        action="store_true",
        help="""Upgrade sql database to latest version:
            add alternative manufacturer table and auditing; make foreign keys
            deferrable; correct unique key in STOCK table. 
            Use --force to rebuild ALL tables: useful when changing schema definition.
            Column names must match between old and new schema.
            Keeps all data untouched.""",
    )
    admin_group.add_argument(
        "-c",
        "--display_config",
        action="store_true",
        help="Show current config",
    )
    admin_group.add_argument(
        "--backup_config",
        action="store_true",
        help="""Backup config dir. Will put config files into
        '.config/backup_%%Y-%%m-%%d-%%H%%M%%s%%f' folder.""",
    )
    admin_group.add_argument(
        "--restore_config",
        action="store_true",
        help="""
            Restore config backup. Allow selection of the backup folder.
            """,
    )
    admin_group.add_argument(
        "--set_local_config",
        action="store_true",
        help="Set config in local directory. You can then adjust manually.",
    )
    admin_group.add_argument(
        "--import_manufacturers",
        metavar="json_file",
        help="""Import alternative manufacturers from json file.
                File content shall be Dictionary with List as values, like this: 
                {manufacturer:[alternative_manufacturer1,alternative_manufacturer2]}
                Keeps what already exists. Use --force to replace.""",
    )
    admin_group.add_argument(
        "--export_manufacturers",
        metavar="json_file",
        help="Export existing alternative manufacturers to a JSON file.",
    )
    admin_group.add_argument(
        "-a",
        "--align_manufacturers",
        action="store_true",
        help="""align manufacturers for the same devices. Will ask user for selection""",
    )
    admin_group.add_argument(
        "--remove_project",
        metavar="PROJECT",
        nargs="+",
        help="""Remove from BOM table all items from PROJECTs.
                Use '%%' if you want to remove all projects.
                Use '?' (including single quote!) to list available projects.
                Does not touch any other table in DB.""",
    )
    admin_group.add_argument(
        "--remove_dev_id",
        metavar="DEV_ID",
        nargs="+",
        default=False,
        help="""Clean all devices from list using device part number. Also from
                all other tables. You can read part number from csv file,
                see --csv option. Refuse to remove devices used in project;
                use force to overcome.""",
    )
    admin_group.add_argument(
        "--remove_shop_id",
        metavar="SHOP_ID",
        nargs="+",
        default=False,
        help="""Remove shop part number from shop table.
                You can read part number from csv file, see --csv option.
                Useful when item not in shop stock any more""",
    )
    cli_admin.add_argument(
        "--force",
        action="store_true",
        help="Force device removal also when used in project",
    )
    cli_admin.add_argument(
        "--csv",
        help="""read device_id list from csv file. See --what_col and
                --filter_col, --filter_val for column selection and filtering""",
    )
    cli_admin.add_argument(
        "-w",
        "--what_col",
        help="Which column to read from csv file.",
    )
    cli_admin.add_argument(
        "-f",
        "--filter_col",
        help="Which column to use for filtering in csv file.",
    )
    cli_admin.add_argument(
        "-v",
        "--filter_val",
        help="What value use to filter in filter_col in csv file.",
    )
    cli_admin.set_defaults(func=admin)


def cli_parser() -> AbbreviationParser:
    """command line parser definition"""
    cli = AbbreviationParser(
        description=f"""
        INVentory management system.
        Store information about available stock, devices info, and shop cost.
        Also store BOM projects (list of devices).
        
        Typical workflow can be:
        Scan all BOM files from location (including sub-folders) and put 
        into BOM table (each element into separate row). Scan only files 
        inside 'bom|BOM' folder. Can be changed in config.py. Each imported file 
        will be treated as project. You can combine multiple project and export to
        file suitable for importing into shop cart. There is also a function to 
        import Shopping cart with prices. If you import shop cart from many shops,
        BOM can export separate file for each shop considering best cost combination.
        Finally, you can commit the selected projects, which will store the
        devices in the STOCK table.

        Output is written in stock.sql db file. If the file is not found, it will be
        created based on sql_scheme.jsonc file.
        Application can import excel files in different formats (from different)
        shops. Format description is in config file. Should be easy to extend.
        Each execution of app is writing used arguments into log file. You can setup 
        in {conf.CONFIG_PATH}/config.py file.

        Configuration of app is searched in '.config' folder starting from current
        folder and up to root. If '.config' is not found will use default
        settings from location where app is installed. SQL database file is inside .config
        folder, so the same applies.
        """,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    command_parser = cli.add_subparsers(title="commands", dest="command")

    _add_bom_import_parser(command_parser)
    _add_shop_cart_import_parser(command_parser)
    _add_transact_parser(command_parser)
    _add_stock_parser(command_parser)
    _add_admin_parser(command_parser)

    return cli


if __name__ == "__main__":
    # when debugging with debugpy, it should be somewhere in path
    # of one of the stack frame
    try:
        if "debugpy" in inspect.stack()[1].filename:
            conf.DEBUG = "debugpy"  # pyright: ignore
    except IndexError:
        # normal call (no debug)
        pass
    parser = cli_parser()
    args = parser.parse_args()

    # check if we have proper sql file
    # but skip to allow upgrading
    args_skip = [getattr(args, a, False) for a in ["sql_upgrade", "restore_config"]]
    if not any(args_skip):
        try:
            check()
        except SqlCheckError as e:
            msg.msg(str(e))
            sys.exit(1)
        except SqlCreateError as e:
            msg.msg(str(e))
            sys.exit(1)
    if conf.DEBUG != "pytest":
        # backup config folder every BACKUP_FREQ days
        last_backup = str_to_date_backup(list_backups()[-1])
        diff = datetime.now() - last_backup
        if diff.days > conf.BACKUP_FREQ:
            msg.msg(f"Last backup {last_backup.strftime('%Y-%b-%d')}. Backuping...")
            backup_config()

    if "func" in args:
        args.func(args)
    else:
        parser.print_help()
