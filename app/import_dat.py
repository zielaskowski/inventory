"""
import/export tools for tables (BOM,SHOP,STOCK)
also commits
"""

import os
import sys
import warnings
from argparse import Namespace

import pandas as pd
from pandas.errors import EmptyDataError, ParserError, ParserWarning

import conf.config as conf
from app import sql
from app.message import msg
from app.tabs import (
    import_tab,
    prepare_project,
    scan_files,
    tab_info,
    tab_template,
)


def stock_import(args: Namespace) -> None:
    """Main stock function"""
    if args.add_project or args.add_device_id or args.add_device_manufacturer:
        add_stock(args=args)
        return
    if args.use_project or args.use_device_id or args.use_device_manufacturer:
        use_stock(args=args)
        return
    if args.info:
        tab_info(tab="STOCK")
        return
    if args.template:
        tab_template(args=args, tab="STOCK")
        return
    if args.export or args.fzf:
        export(args, "STOCK")
        return
    files = scan_files(args)
    for file in files:
        new_stock = import_file(args, file)
        if new_stock.empty:
            continue
        import_tab(
            dat=new_stock,
            tab="STOCK",
            args=args,
            file=file,
        )


def shop_import(args: Namespace) -> None:
    """import shopping cart from file"""
    if args.info:
        tab_info(tab="SHOP")
        return
    if args.template:
        tab_template(args=args, tab="SHOP")
        return
    if args.export:
        export(args, "SHOP")
        return

    files = scan_files(args)
    for file in files:
        new_stock = import_file(args, file)
        if new_stock.empty:
            continue
        import_tab(
            dat=new_stock,
            tab="SHOP",
            args=args,
            file=file,
        )


def bom_import(args: Namespace) -> None:
    """
    import BOM from file
    """
    if args.info:
        tab_info(tab="BOM")
        return
    if args.template:
        tab_template(args=args, tab="BOM")
        return
    if args.export:
        export(args, "BOM")
        return

    files = scan_files(args)
    for file in files:
        new_stock = import_file(args, file)
        if new_stock.empty:
            continue
        import_tab(
            dat=new_stock,
            tab="BOM",
            args=args,
            file=file,
        )


def import_csv(file: str, data_format: str) -> pd.DataFrame:
    """import csv using format described in config.py"""
    msg.import_file(file, data_format)
    read_kwargs = {
        k: v
        for k, v in conf.import_format[data_format].items()
        if k not in conf.IMPORT_FORMAT_SPECIAL_KEYS
    }
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", ParserWarning)
            new_bom = pd.read_csv(file, **read_kwargs)
    except ParserWarning as err:
        if "Length of header" in str(err):
            msg.unknown_import(err)
            return pd.DataFrame()
        raise
    except ParserError as err:
        msg.unknown_import(err)
        return pd.DataFrame()
    except EmptyDataError as err:
        msg.unknown_import(err)
        return pd.DataFrame()
    except UnicodeDecodeError as err:
        msg.unknown_import(err)
        return pd.DataFrame()
    return new_bom.copy()


def import_xls(file: str, data_format: str) -> pd.DataFrame:
    """
    import excel using format described in config.py
    based on file source format provide args and kwargs
    of read_excel() function
    """
    msg.import_file(file, data_format)
    try:
        new_bom = pd.read_excel(
            file,
            **{
                k: v
                for k, v in conf.import_format[data_format].items()
                if k not in conf.IMPORT_FORMAT_SPECIAL_KEYS
            },
        )
    except ParserError as e:
        msg.unknown_import(e)
        return pd.DataFrame()
    except EmptyDataError as err:
        msg.unknown_import(err)
        return pd.DataFrame()
    except ValueError as e:
        msg.unknown_import(e)
        return pd.DataFrame()
    except FileNotFoundError as e:
        msg.unknown_import(e)
        return pd.DataFrame()
    return new_bom.copy()


def import_file(args: Namespace, file: str) -> pd.DataFrame:
    """import files"""
    file_ext = conf.import_format[args.format].get("file_ext", "")
    if "csv" in file_ext:
        return import_csv(file, args.format)
    if "xls" in file_ext or "xlsx" in file_ext:
        return import_xls(file, args.format)
    msg.msg(
        "Unknown file format. Make sure you have proper 'file_ext' value in 'config.py'"
    )
    sys.exit(1)


def export(args: Namespace, tab: str) -> None:  # pylint: disable=too-many-branches
    """print or export data in BOM table"""
    if tab == "BOM":
        if (projects := prepare_project(args.export)) == []:
            return
        df = sql.getDF(tab=tab, search=projects, where=[conf.BOM_PROJECT], follow=True)
        cols = conf.BOM_EXPORT_COL
    elif tab == "STOCK":
        df = sql.getDF(tab=tab, follow=True)
        if df.empty:
            msg.msg(f"No data in table {tab}.")
            sys.exit(0)
        # add shop id and projects
        df_shop = sql.getDF(tab="SHOP")
        df_bom = sql.getDF(tab="BOM")
        if not df_shop.empty:
            df = pd.merge(
                left=df,
                right=df_shop,
                left_on=conf.DEV_HASH,
                right_on=conf.SHOP_HASH,
                suffixes=("", "_drop"),
                how="left",
            )
        if not df_bom.empty:
            df = pd.merge(
                left=df,
                right=df_bom,
                left_on=conf.DEV_HASH,
                right_on=conf.BOM_HASH,
                suffixes=("", "_drop"),
                how="left",
            )
        df.drop(
            columns=[col for col in df.columns if col.endswith("_drop")], inplace=True
        )
        cols = [
            c
            for c in conf.STOCK_EXPORT_COL + [conf.SHOP_ID, conf.BOM_PROJECT]
            if c in df.columns
        ]
    else:
        df = sql.getDF(tab=tab, follow=True)
        cols = df.columns
    if df.empty:
        msg.msg(f"No data in table {tab}.")
        sys.exit(1)
    df.drop(columns=conf.NO_EXPORT_COLS, inplace=True, errors="ignore")
    if args.export_columns:
        try:
            df = df[args.export_columns]
        except KeyError as e:
            msg.msg(str(e))
            msg.msg("Here columns info:")
            tab_info(tab)
            sys.exit(1)
    else:
        df = df[cols]
    if getattr(args, "fzf", False):
        file = conf.TEMP_DIR + "stock_export.csv"
        df.to_csv(
            file,
            columns=[c for c in cols if c != conf.DEV_DESC] + [conf.DEV_DESC],
            sep="|",
            index=False,
        )
        print(file)
        return
    if not args.file:

        def truncate(width):
            return lambda x: str(x)[:width] + (".." if len(str(x)) > width else "")

        formatter = {
            c: truncate(w) for c, w in conf.COL_WIDTH.items() if c in df.columns
        }
        col_width = {c: w + 4 for c, w in conf.COL_WIDTH.items() if c in df.columns}
        print(
            df.to_string(
                index=False,
                formatters=formatter,  # pyright: ignore
                col_space=col_width,  # pyright: ignore
            )
        )
        return
    df.to_csv(os.path.join(args.dir, args.file), index=False)


def add_stock(args: Namespace) -> None:
    """commit projects"""
    projects = []
    if args.add_project:
        if (projects := prepare_project(projects=args.add_project)) == []:
            return
        dat = sql.getDF(
            tab="BOM",
            search=projects,
            where=[conf.BOM_PROJECT],
            follow=True,
        )
        dat["use_qty"] = dat[conf.BOM_QTY] * args.qty
        if dat.empty:
            msg.msg("No devices in database")
            sys.exit(1)
    else:
        dat = sql.getDF("DEVICE", follow=True)
    if args.add_device_id:
        dat = dat.loc[dat[conf.DEV_ID] == args.add_device_id, :]
        dat["use_qty"] = 1
    if args.add_device_manufacturer:
        dat = dat.loc[dat[conf.DEV_MAN] == args.add_device_manufacturer, :]
        dat["use_qty"] = 1
    if dat.empty:
        msg.stock_add(
            dev_id=args.use_device_id,
            dev_man=args.use_device_manufacturer,
            no_devs=True,
        )
        return
    # collect stock
    # add 'empty' devices that we want to use
    # other way we have problem with adding to missing devs in stock
    zero_stock = dat.copy(deep=True)
    zero_stock[conf.STOCK_QTY] = 0
    zero_stock[conf.STOCK_HASH] = zero_stock[conf.DEV_HASH]
    sql.put(zero_stock, "STOCK", on_conflict={"action": "IGNORE"})
    stock = sql.getDF(tab="STOCK")
    # merge and add
    dat = pd.merge(
        left=dat,
        left_on=conf.DEV_HASH,
        right=stock,
        right_on=conf.STOCK_HASH,
        how="left",
    )

    dat[conf.STOCK_QTY] = dat[conf.STOCK_QTY] + dat["use_qty"]
    sql.edit(
        tab="STOCK",
        new_val=dat[conf.STOCK_QTY].to_list(),
        col=conf.STOCK_QTY,
        search=dat[conf.DEV_HASH].to_list(),
        where=conf.STOCK_HASH,
    )
    msg.stock_add(
        project=projects,
        dev_id=args.add_device_id,
        dev_man=args.add_device_manufacturer,
    )


def use_stock(args: Namespace) -> None:
    """
    remove devices from stock
    base on project or dev_id or dev_man
    """
    projects = []
    # prepare devices to use
    if args.use_project:
        if (projects := prepare_project(projects=args.use_project)) == []:
            return
        dat = sql.getDF(
            tab="BOM",
            search=projects,
            where=[conf.BOM_PROJECT],
            follow=True,
        )
        dat["use_qty"] = dat[conf.BOM_QTY] * args.qty
    else:
        dat = sql.getDF("DEVICE")
    if args.use_device_id:
        dat = dat.loc[dat[conf.DEV_ID] == args.use_device_id, :]
        dat["use_qty"] = 1
    if args.use_device_manufacturer:
        dat = dat.loc[dat[conf.DEV_MAN] == args.use_device_manufacturer, :]
        dat["use_qty"] = 1
    if dat.empty:
        msg.stock_use(
            dev_id=args.use_device_id,
            dev_man=args.use_device_manufacturer,
            no_devs=True,
        )
        return
    # collect stock
    stock = sql.getDF(tab="STOCK")
    if stock.empty:
        msg.stock_use(no_stock=True)
        return
    # merge and substract
    dat = pd.merge(
        left=dat,
        left_on=conf.DEV_HASH,
        right=stock,
        right_on=conf.STOCK_HASH,
        how="left",
    )
    dat[conf.STOCK_QTY] = dat[conf.STOCK_QTY] - dat["use_qty"]
    # do we have enough stock?
    dat_missing = dat.loc[(dat[conf.STOCK_QTY] < 0) | (dat[conf.STOCK_QTY].isna()), :]
    if not dat_missing.empty:
        if conf.BOM_PROJECT in dat_missing.columns:
            missing_proj = dat_missing[conf.BOM_PROJECT].unique()
        else:
            missing_proj = None
        msg.stock_use(
            project=missing_proj,
            dev_id=args.use_device_id,
            dev_man=args.use_device_manufacturer,
            not_enough=True,
        )
        return
    # remove what zeroed
    stock_end = dat.loc[dat[conf.STOCK_QTY] == 0, :]
    if not stock_end.empty:
        sql.rm(tab="STOCK", value=stock_end[conf.DEV_HASH], column=[conf.STOCK_HASH])
        msg.stock_use(
            project=projects,
            dev_id=args.use_device_id,
            dev_man=args.use_device_manufacturer,
        )
        return
    new_stock = dat.loc[dat[conf.STOCK_QTY] > 0, :]
    sql.edit(
        tab="STOCK",
        new_val=new_stock[conf.STOCK_QTY].to_list(),
        col=conf.STOCK_QTY,
        search=new_stock[conf.DEV_HASH].to_list(),
        where=conf.STOCK_HASH,
    )
    msg.stock_use(
        project=projects,
        dev_id=args.use_device_id,
        dev_man=args.use_device_manufacturer,
    )
