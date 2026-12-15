"""Open an .xlsx in headless LibreOffice, recalculate everything, print cell values as JSON.

Usage: python3 lo_recalc.py <file.xlsx> <sheet name> <first row> <last row>
Prints {"rows": {"<row>": {"F": ..., "bars": [G..AA], "AB": ..., "AC": ...}}, "title": ..., "g2": ...}
Used by lookaheadWeeklyCore.test.js to check the writer against a real spreadsheet engine.
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time

import uno
from com.sun.star.beans import PropertyValue


def prop(name, value):
    p = PropertyValue()
    p.Name = name
    p.Value = value
    return p


def main():
    path, sheet_name, first, last = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
    profile = tempfile.mkdtemp(prefix="lo-profile-")
    port = 20000 + (os.getpid() % 20000)
    proc = subprocess.Popen(
        [
            "soffice",
            "--headless",
            "--invisible",
            "--nologo",
            "--norestore",
            "--nodefault",
            f"-env:UserInstallation=file://{profile}",
            f"--accept=socket,host=127.0.0.1,port={port};urp;",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        local = uno.getComponentContext()
        resolver = local.ServiceManager.createInstanceWithContext("com.sun.star.bridge.UnoUrlResolver", local)
        ctx = None
        for _ in range(120):
            try:
                ctx = resolver.resolve(f"uno:socket,host=127.0.0.1,port={port};urp;StarOffice.ComponentContext")
                break
            except Exception:
                time.sleep(0.25)
        if ctx is None:
            raise RuntimeError("LibreOffice did not start")
        desktop = ctx.ServiceManager.createInstanceWithContext("com.sun.star.frame.Desktop", ctx)
        url = uno.systemPathToFileUrl(os.path.abspath(path))
        doc = desktop.loadComponentFromURL(url, "_blank", 0, (prop("Hidden", True), prop("ReadOnly", True)))
        doc.calculateAll()
        sheet = doc.Sheets.getByName(sheet_name)

        def value(col, row):
            cell = sheet.getCellByPosition(col, row - 1)
            t = cell.Type.value
            if t == "EMPTY":
                return None
            if t == "VALUE":
                return cell.Value
            if t == "TEXT":
                return cell.String
            # FORMULA: com.sun.star.sheet.FormulaResult VALUE=1, STRING=2, ERROR=4
            err = cell.getError()
            if err:
                return {"error": err}
            if cell.FormulaResultType2 == 1:
                return cell.Value
            return cell.String

        rows = {}
        for r in range(first, last + 1):
            rows[str(r)] = {
                "A": value(0, r),
                "F": value(5, r),
                "bars": [value(c, r) for c in range(6, 27)],
                "AB": value(27, r),
                "AC": value(28, r),
            }
        out = {"title": value(0, 1), "g2": value(6, 2), "aa2": value(26, 2), "rows": rows}
        doc.close(True)
        print(json.dumps(out))
    finally:
        try:
            desktop.terminate()
        except Exception:
            pass
        try:
            proc.wait(timeout=10)
        except Exception:
            proc.kill()
        shutil.rmtree(profile, ignore_errors=True)


if __name__ == "__main__":
    main()
