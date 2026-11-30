#!/usr/bin/env python3
"""Build the static seven-slide companion. Requires reportlab.

Run: python build_pdf.py
Visible copy comes from the adjacent HTML deck. Charts remain native PDF text
and rectangles. The PDF contains no videos or interactive speaker notes.
"""
from html.parser import HTMLParser
from pathlib import Path
from reportlab.pdfgen import canvas
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.lib.colors import HexColor

HERE = Path(__file__).resolve().parent
SOURCE = HERE / "04-talk-ai-learning.html"
OUTPUT = HERE / "04-talk-ai-learning.pdf"

class Node:
    def __init__(self, tag="root", attrs=()):
        self.tag, self.attrs, self.children = tag, dict(attrs), []
    def text(self):
        return "".join(c.text() if isinstance(c, Node) else c for c in self.children).strip()
    def find(self, tag=None, cls=None):
        result = []
        for c in self.children:
            if isinstance(c, Node):
                if (tag is None or c.tag == tag) and (cls is None or cls in c.attrs.get("class", "").split()):
                    result.append(c)
                result.extend(c.find(tag, cls))
        return result
    def one(self, tag=None, cls=None):
        return self.find(tag, cls)[0]

class Parser(HTMLParser):
    def __init__(self):
        super().__init__(); self.root = Node(); self.stack = [self.root]
    def handle_starttag(self, tag, attrs):
        if tag == "br":
            self.stack[-1].children.append("\n"); return
        n = Node(tag, attrs); self.stack[-1].children.append(n)
        if tag not in {"meta", "input", "link", "hr", "img", "source", "wbr"}: self.stack.append(n)
    def handle_endtag(self, tag):
        for i in range(len(self.stack)-1, 0, -1):
            if self.stack[i].tag == tag:
                self.stack = self.stack[:i]; break
    def handle_data(self, data): self.stack[-1].children.append(data)

parser = Parser(); parser.feed(SOURCE.read_text())
slides = parser.root.find("section", "slide")
assert len(slides) == 7
regular = Path("/System/Library/Fonts/Supplemental/Arial.ttf")
bold = Path("/System/Library/Fonts/Supplemental/Arial Bold.ttf")
if regular.exists() and bold.exists():
    pdfmetrics.registerFont(TTFont("Deck", str(regular)))
    pdfmetrics.registerFont(TTFont("Deck-Bold", str(bold)))
else:
    from reportlab.pdfbase.pdfmetrics import Font
    pdfmetrics.registerFont(Font("Deck", "Helvetica", "WinAnsiEncoding"))
    pdfmetrics.registerFont(Font("Deck-Bold", "Helvetica-Bold", "WinAnsiEncoding"))

PAPER, INK, MUTED = "#f4f1e9", "#172529", "#65716e"
ORANGE, MINT, NIGHT, SOFT, IDLE = "#bc481e", "#b9e6cc", "#122428", "#adc0bb", "#43585c"
c = canvas.Canvas(str(OUTPUT), pagesize=(960, 540), pageCompression=1)
c.setTitle("Learning with AI: From Answers to Experiments")
c.setSubject("Seven slides for a 14-minute English technical talk and 3-minute discussion")
c.setAuthor("Khien")

def text(value, x, top, size=28, color=INK, weight=False, width=1136, leading=None):
    """Draw wrapped editable text with CSS-like top coordinates."""
    face = "Deck-Bold" if weight else "Deck"
    leading = leading or size * 1.25
    lines = []
    for paragraph in value.split("\n"):
        line = ""
        for word in paragraph.split():
            candidate = (line + " " + word).strip()
            if pdfmetrics.stringWidth(candidate, face, size) > width and line:
                lines.append(line); line = word
            else: line = candidate
        lines.append(line)
    c.setFillColor(HexColor(color)); c.setFont(face, size)
    baseline = 720 - top - size * .82
    for line in lines:
        if pdfmetrics.stringWidth(line, face, size) > width + 1:
            raise ValueError(f"Text too wide: {line}")
        if baseline < 20: raise ValueError(f"Text below page: {line}")
        c.drawString(x, baseline, line); baseline -= leading
    return top + len(lines) * leading

def rectangle(x, top, w, h, color):
    c.setFillColor(HexColor(color)); c.rect(x,720-top-h,w,h,fill=1,stroke=0)

def base(index):
    slide = slides[index]; dark = "dark" in slide.attrs.get("class", "")
    c.saveState(); c.scale(.75, .75)
    rectangle(0, 0, 1280, 720, NIGHT if dark else PAPER)
    text(slide.one(cls="page").text(),1130,671,18,SOFT if dark else MUTED,width=80)
    foot = slide.find(cls="footnote")
    if foot: text(foot[0].text(),72,658,17,SOFT if dark else MUTED,width=1020,leading=21)
    if index: text(slide.one("h2").text(),72,62,54,PAPER if dark else INK,True,1136,58)
    return slide

def finish(): c.restoreState(); c.showPage()

s=base(0)
text(s.one(cls="eyebrow").text().upper(),72,62,19,MUTED,True)
text("Learning",72,162,106,INK,True,760,108)
text("with",72,270,106,INK,True,300)
text("AI",330,270,106,ORANGE,True,300)
text(s.one(cls="subtitle").text(),72,413,37,INK,width=820)
text(s.one(cls="case").text(),72,525,24,MUTED,width=850)
text(s.one(cls="question").text(),868,190,36,ORANGE,width=340,leading=45)
finish()

s=base(1)
text(s.one("blockquote").text(),72,202,48,INK,width=450,leading=57)
text(s.one(cls="attribution").text(),72,354,20,MUTED,width=450)
for i, row in enumerate(s.one("ol").find("li")):
    y=200+i*126
    text(row.one(cls="number").text(),602,y+3,20,ORANGE,width=40)
    text(row.one("h3").text(),649,y,29,INK,True,width=559)
    text(row.one("p").text(),649,y+43,23,MUTED,width=559)
finish()

s=base(2)
prediction=s.one(cls="prediction")
values=prediction.find(cls="value"); labels=prediction.find(cls="label")
for i, x in enumerate((72,478)):
    text(values[i].text(),x,182,164,MINT if i==0 else PAPER,width=340,leading=170)
    text(labels[i].text(),x,364,29,PAPER,width=400)
text(s.one(cls="prompt").text(),72,456,37,PAPER,width=1136)
text(s.one(cls="scope").text(),72,522,22,SOFT,width=1136)
finish()

def result_chart(slide, top):
    rows=slide.find(cls="result-row")
    for i,row in enumerate(rows):
        y=top+i*115
        broker=row.one(cls="broker")
        broker_name="".join(x for x in broker.children if isinstance(x,str)).strip()
        text(broker_name,72,y+4,28,PAPER,width=270)
        text(broker.one("small").text(),72,y+45,20,SOFT,width=270)
        pos=370
        for segment in row.one(cls="bar").find("span"):
            percent=float(segment.attrs["style"].split(":")[1].strip("%"))
            w=640*percent/100
            busy="busy" in segment.attrs.get("class","")
            rectangle(pos,y,w,66,MINT if busy else IDLE)
            label=segment.text(); size=23
            tw=pdfmetrics.stringWidth(label,"Deck-Bold",size)
            text(label,pos+(w-tw)/2,y+21,size,NIGHT if busy else PAPER,True,width=w)
            pos+=w
        elapsed=row.one(cls="elapsed")
        value="".join(x for x in elapsed.children if isinstance(x,str)).strip()
        size=43; tw=pdfmetrics.stringWidth(value,"Deck",size)
        text(value,1208-tw,y+5,size,PAPER,width=170)
        small=elapsed.find("small")
        if small: text(small[0].text(),1050,y+55,18,SOFT,width=158)

s=base(3)
text("Busy workers",72,175,21,MINT,width=230)
text("Idle workers",265,175,21,SOFT,width=230)
result_chart(s,229)
text(s.one(cls="result-question").text(),72,500,37,MINT,width=1136)
finish()

s=base(4)
result_chart(s,234)
finding=s.one(cls="finding").text().split("\n")
text(finding[0],72,498,31,PAPER,width=1136)
text(finding[1],72,543,31,MINT,width=1136)
finish()

s=base(5)
text(s.one(cls="parameter").text(),72,155,24,INK,width=1136)
expect=s.one(cls="expectation")
for i,col in enumerate([n for n in expect.children if isinstance(n,Node)]):
    x=72+i*610
    text(col.one(cls="label").text(),x,220,27,MUTED,width=500)
    text(col.one(cls="value").text(),x,264,155,ORANGE if i else INK,True,width=500,leading=164)
    text(col.one(cls="explanation").text(),x,440,27,INK,width=520)
text(s.one(cls="moral").text(),72,541,30,INK,width=1136)
finish()

s=base(6)
steps=[n for n in s.one(cls="method").children if isinstance(n,Node)]
for i,step in enumerate(steps):
    x=72+i*293
    text(step.one(cls="step").text(),x,185,20,SOFT,width=240)
    text(step.one("h3").text(),x,231,40,MINT,True,width=250)
    paragraphs=step.find("p")
    text(paragraphs[1].text(),x,294,23,PAPER,width=250,leading=32)
closing=s.one(cls="closing").text().split("\n")
text(closing[0],72,449,32,PAPER,width=1136)
text(closing[1],72,497,32,MINT,width=1136)
finish()
c.save()
print(OUTPUT)
