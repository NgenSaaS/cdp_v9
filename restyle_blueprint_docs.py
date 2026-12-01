from pathlib import Path

from docx import Document
from docx.enum.section import WD_SECTION
from docx.enum.style import WD_STYLE_TYPE
from docx.enum.table import WD_TABLE_ALIGNMENT, WD_CELL_VERTICAL_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH, WD_BREAK
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Inches, Pt, RGBColor

SOURCE = Path(r"C:\Users\Praburaj R\Downloads\Chennai_Corporate_Blueprint_Master_Design_Package\Master_Documents")
OUTPUT = Path("output") / "chennai_corporate_blueprint_restyled"

BLUE = "6689BD"
LIGHT_BLUE = "D9E7FA"
GREEN = "9AC58A"
PALE_GREEN = "EEF8E9"
PALE_BLUE = "F3F7FD"
CHARCOAL = "4F555C"
BLACK = "000000"
FONT = "Arial"

DOCS = {
    "01_Founders_Alignment_Discussion_Pack.docx": ("Founders Alignment Discussion Pack", "01"),
    "02_Business_Plan_and_Operating_Strategy.docx": ("Business Plan and Operating Strategy", "02"),
    "03_Market_Research_and_Entry_Strategy.docx": ("Market Research and Entry Strategy", "03"),
    "04_Legal_and_Governance_Template_Handbook.docx": ("Legal and Governance Template Handbook", "04"),
    "05_Director_KYC_Incorporation_Compliance_Checklist.docx": ("Director KYC Incorporation Compliance Checklist", "05"),
}


def set_font(run, size=None, bold=None, color=None, name=FONT):
    run.font.name = name
    run._element.get_or_add_rPr().get_or_add_rFonts().set(qn("w:ascii"), name)
    run._element.get_or_add_rPr().get_or_add_rFonts().set(qn("w:hAnsi"), name)
    if size is not None:
        run.font.size = Pt(size)
    if bold is not None:
        run.bold = bold
    if color:
        run.font.color.rgb = RGBColor.from_string(color)


def shade(cell, color):
    tc_pr = cell._tc.get_or_add_tcPr()
    shd = tc_pr.find(qn("w:shd"))
    if shd is None:
        shd = OxmlElement("w:shd")
        tc_pr.append(shd)
    shd.set(qn("w:fill"), color)


def borders(table, color="B7CCE5"):
    tbl_pr = table._tbl.tblPr
    borders_el = tbl_pr.first_child_found_in("w:tblBorders")
    if borders_el is None:
        borders_el = OxmlElement("w:tblBorders")
        tbl_pr.append(borders_el)
    for edge in ("top", "left", "bottom", "right", "insideH", "insideV"):
        el = borders_el.find(qn(f"w:{edge}"))
        if el is None:
            el = OxmlElement(f"w:{edge}")
            borders_el.append(el)
        el.set(qn("w:val"), "single")
        el.set(qn("w:sz"), "6")
        el.set(qn("w:color"), color)


def set_cell_margins(cell, top=95, start=110, bottom=95, end=110):
    tc = cell._tc
    tc_pr = tc.get_or_add_tcPr()
    tc_mar = tc_pr.first_child_found_in("w:tcMar")
    if tc_mar is None:
        tc_mar = OxmlElement("w:tcMar")
        tc_pr.append(tc_mar)
    for m, value in (("top", top), ("start", start), ("bottom", bottom), ("end", end)):
        node = tc_mar.find(qn(f"w:{m}"))
        if node is None:
            node = OxmlElement(f"w:{m}")
            tc_mar.append(node)
        node.set(qn("w:w"), str(value))
        node.set(qn("w:type"), "dxa")


def set_paragraph_border(paragraph, color=GREEN, size="8", space="8"):
    p_pr = paragraph._p.get_or_add_pPr()
    borders_el = p_pr.find(qn("w:pBdr"))
    if borders_el is None:
        borders_el = OxmlElement("w:pBdr")
        p_pr.append(borders_el)
    bottom = borders_el.find(qn("w:bottom"))
    if bottom is None:
        bottom = OxmlElement("w:bottom")
        borders_el.append(bottom)
    bottom.set(qn("w:val"), "single")
    bottom.set(qn("w:sz"), size)
    bottom.set(qn("w:space"), space)
    bottom.set(qn("w:color"), color)


def page_field(paragraph):
    run = paragraph.add_run()
    begin = OxmlElement("w:fldChar")
    begin.set(qn("w:fldCharType"), "begin")
    instr = OxmlElement("w:instrText")
    instr.set(qn("xml:space"), "preserve")
    instr.text = " PAGE "
    end = OxmlElement("w:fldChar")
    end.set(qn("w:fldCharType"), "end")
    run._r.append(begin)
    run._r.append(instr)
    run._r.append(end)
    set_font(run, 9, True, BLUE)


def insert_before(first_paragraph, text, style=None):
    p = OxmlElement("w:p")
    first_paragraph._p.addprevious(p)
    from docx.text.paragraph import Paragraph
    para = Paragraph(p, first_paragraph._parent)
    if style:
        para.style = style
    if text:
        para.add_run(text)
    return para


def add_cover(doc, title, doc_num):
    first = doc.paragraphs[0]
    brand = insert_before(first, "CHENNAI CORPORATE BLUEPRINT")
    brand.alignment = WD_ALIGN_PARAGRAPH.LEFT
    brand.paragraph_format.space_before = Pt(72)
    brand.paragraph_format.space_after = Pt(26)
    set_font(brand.runs[0], 13, True, BLUE)

    title_p = insert_before(first, title, "Title")
    title_p.paragraph_format.space_after = Pt(16)
    for run in title_p.runs:
        set_font(run, 30, False, BLACK)

    sub = insert_before(first, "Master Design Package")
    sub.paragraph_format.space_after = Pt(28)
    set_font(sub.runs[0], 15, False, CHARCOAL)
    set_paragraph_border(sub, GREEN, "6", "12")

    meta = insert_before(first, f"DOCUMENT {doc_num}  |  Chennai, India")
    meta.paragraph_format.space_before = Pt(14)
    meta.paragraph_format.space_after = Pt(178)
    set_font(meta.runs[0], 11, True, BLUE)

    end = insert_before(first, "Prepared for founders, directors and professional advisers")
    end.paragraph_format.space_after = Pt(0)
    set_font(end.runs[0], 10, False, CHARCOAL)
    end.add_run().add_break(WD_BREAK.PAGE)


def style_document(doc, title, doc_num):
    section = doc.sections[0]
    section.top_margin = Inches(0.72)
    section.bottom_margin = Inches(0.62)
    section.left_margin = Inches(0.78)
    section.right_margin = Inches(0.78)

    normal = doc.styles["Normal"]
    normal.font.name = FONT
    normal._element.rPr.rFonts.set(qn("w:ascii"), FONT)
    normal._element.rPr.rFonts.set(qn("w:hAnsi"), FONT)
    normal.font.size = Pt(10.5)
    normal.font.color.rgb = RGBColor.from_string(BLACK)
    normal.paragraph_format.space_after = Pt(7)
    normal.paragraph_format.line_spacing = 1.12

    for name, size, color, caps in (("Title", 30, BLACK, False), ("Heading 1", 20, BLACK, False),
                                    ("Heading 2", 13, BLUE, True), ("Heading 3", 11, BLUE, False)):
        style = doc.styles[name]
        style.font.name = FONT
        style._element.rPr.rFonts.set(qn("w:ascii"), FONT)
        style._element.rPr.rFonts.set(qn("w:hAnsi"), FONT)
        style.font.size = Pt(size)
        style.font.color.rgb = RGBColor.from_string(color)
        style.font.bold = name != "Title" and name != "Heading 1"
        style.font.all_caps = caps
        style.paragraph_format.space_before = Pt(20 if name == "Heading 1" else 12)
        style.paragraph_format.space_after = Pt(8)
        style.paragraph_format.keep_with_next = True

    add_cover(doc, title, doc_num)

    # Apply the typography system to all content, preserving intentional emphasis.
    for p in doc.paragraphs:
        if not p.text.strip():
            continue
        name = p.style.name
        if name == "Heading 1":
            set_paragraph_border(p, GREEN, "6", "7")
            for r in p.runs:
                set_font(r, 20, False, BLACK)
        elif name == "Heading 2":
            for r in p.runs:
                set_font(r, 13, True, BLUE)
        elif name == "Heading 3":
            for r in p.runs:
                set_font(r, 11, True, BLUE)
        elif name.startswith("List"):
            p.paragraph_format.space_after = Pt(4)
            for r in p.runs:
                set_font(r, 10.25, None, BLACK)
        else:
            for r in p.runs:
                set_font(r, 10.5, None, BLACK)

    for table_idx, table in enumerate(doc.tables):
        table.alignment = WD_TABLE_ALIGNMENT.CENTER
        table.autofit = True
        borders(table)
        for row_idx, row in enumerate(table.rows):
            for cell in row.cells:
                cell.vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.CENTER
                set_cell_margins(cell)
                if row_idx == 0:
                    shade(cell, LIGHT_BLUE)
                elif row_idx % 2 == 0:
                    shade(cell, PALE_BLUE if table_idx % 2 == 0 else PALE_GREEN)
                for p in cell.paragraphs:
                    p.paragraph_format.space_after = Pt(2)
                    p.paragraph_format.line_spacing = 1.05
                    for r in p.runs:
                        set_font(r, 9.5, row_idx == 0, BLACK)

    # Blue-and-green template footer, with a compact page number field.
    footer = section.footer
    fp = footer.paragraphs[0]
    fp.clear()
    fp.alignment = WD_ALIGN_PARAGRAPH.RIGHT
    fp.paragraph_format.space_before = Pt(4)
    set_paragraph_border(fp, GREEN, "5", "3")
    label = fp.add_run("CHENNAI CORPORATE BLUEPRINT  |  PAGE ")
    set_font(label, 9, True, BLUE)
    page_field(fp)


def main():
    OUTPUT.mkdir(parents=True, exist_ok=True)
    for filename, (title, number) in DOCS.items():
        doc = Document(SOURCE / filename)
        style_document(doc, title, number)
        doc.save(OUTPUT / filename)
        print(OUTPUT / filename)


if __name__ == "__main__":
    main()
