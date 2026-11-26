from pathlib import Path
import fitz, re, html

folder=Path('evaluation/saglu-suite-20261126-021403')
md=(folder/'report.md').read_text(encoding='utf-8')
sections=re.split(r'\n## ',md)[1:]
pdf=fitz.open()
pdf.set_metadata(dict(title='DISCO and SAGLU on Emulab',subject='Live experiments on sender-side delay compensation',keywords='DISCO, PICO, SAGLU, Emulab, streaming synchronization'))
W,H=780,884
M=44
teal=(0.025,0.36,0.36)
ink=(0.09,0.16,0.22)
def inline(s):
    s=html.escape(s)
    s=re.sub(r'\*\*(.*?)\*\*',r'<b>\1</b>',s)
    s=re.sub(r'(?<!\*)\*([^*]+)\*',r'<i>\1</i>',s)
    def link(m):
        target=m[2]
        if target.startswith('https://'):
            return '<a href="'+target+'">'+m[1]+'</a>'
        return m[1]
    return re.sub(r'\[([^\]]+)\]\(([^)]+)\)',link,s)
def htmlblock(page,y,body,size,kind):
    css=f"""
    * {{ font-family: sans-serif; }}
    body {{ margin: 0; padding: 0; font-size: {size}pt; color:#233540; line-height:1.38; }}
    p,h1 {{margin:0; padding:0;}}
    h1 {{font-family:serif; font-weight:bold; color:#102d39; font-size:27pt; line-height:1.1;}}
    b {{ color:#133a45; }} a {{ color:#006862; }}
    table {{width:100%;border-collapse:collapse;font-size:{size}pt;line-height:1.20;}}
    th {{background:#19545b;color:white;text-align:left;padding:5pt;vertical-align:middle;}}
    td {{padding:5pt;vertical-align:top;border-bottom:0.5pt solid #d6e2e0;}}
    .shade {{background:#eff5f4;}}
    """
    rect=fitz.Rect(M,y,W-M,H-38)
    if rect.height<5: raise ValueError((kind,y))
    spare,scale=page.insert_htmlbox(rect,body,css=css,scale_low=1)
    if spare <0: raise ValueError((kind,y))
    return y+rect.height-spare
def blocks(section):
    title,body=section.split('\n',1)
    return title,body.strip().split('\n\n')
toc=[]; figpages=0
for i,section in enumerate(sections,1):
    title,bs=blocks(section)
    for attempt in range(8):
        page=pdf.new_page(width=W,height=H)
        width=W-2*M
        y=48
        page.insert_text((M,30),'DISCO   /   NETWORK SYSTEMS EVALUATION',fontsize=9,color=teal,fontname='hebo')
        page.insert_text((W-162,30),'EMULAB  /  NOV 2026',fontsize=9,color=teal,fontname='helv')
        page.draw_line((M,39),(W-M,39),color=(.70,.80,.80),width=.6)
        nfig=0
        try:
            if i==1:
                y=htmlblock(page,y,'<h1>DISCO and SAGLU on Emulab</h1>',12,'main')+4
                y=htmlblock(page,y,'<p><b>Sender-side delay compensation and receiver synchronization</b></p>',16,'sub')+15
            y=htmlblock(page,y,'<h1>'+html.escape(title)+'</h1>',12,'title')+14
            for b in bs:
                if b.startswith('!['):
                    caption,file=re.match(r'!\[(.*)\]\((.*)\)',b).groups()
                    src=fitz.open(folder/Path(file).with_suffix('.pdf'))
                    ratio=src[0].rect.width/src[0].rect.height
                    maxh=(480 if file=='deadlines.png' else 375)*(1-attempt*.048)
                    fw=min(width, maxh*ratio)
                    fh=fw/ratio
                    x=(W-fw)/2
                    if y+fh>H-70: raise ValueError(('fig',y+fh))
                    page.show_pdf_page(fitz.Rect(x,y,x+fw,y+fh),src,0)
                    src.close()
                    y+=fh+6
                    y=htmlblock(page,y,'<p><b>'+inline(caption)+'</b></p>',10.6,'caption')+12
                    nfig+=1
                elif b.startswith('|'):
                    rows=[line.strip().strip('|').split('|') for line in b.splitlines()]
                    rows.pop(1)
                    tab='<table>'
                    for j,row in enumerate(rows):
                        tag='th' if j==0 else 'td'; attr=' class="shade"' if j and j%2 else ''
                        tab+='<tr>'+''.join('<'+tag+attr+'>'+inline(c.strip())+'</'+tag+'>' for c in row)+'</tr>'
                    tab+='</table>'
                    y=htmlblock(page,y,tab,(10.8 if len(rows[0])<6 else 10.5)-attempt*.25,'table')+12
                else:
                    y=htmlblock(page,y,'<p>'+inline(b)+'</p>',12.6-attempt*.35,'text')+11
            if y>H-36: raise ValueError(('bottom',y))
            page.draw_line((M,H-32),(W-M,H-32),color=(.72,.79,.79),width=.5)
            page.insert_text((M,H-17),'DISCO + PICO   /   SAGLU APPLICATION-PING EMULATION',fontsize=8.1,color=teal)
            page.insert_text((W-M-17,H-17),str(i).zfill(2),fontsize=9,color=ink,fontname='hebo')
            toc.append([1,title,i]);figpages+=nfig
            print(i,attempt,round(y),title)
            break
        except ValueError:
            pdf.delete_page(-1)
            if attempt==7: raise
assert figpages==md.count('![Figure')
pdf.set_toc(toc)
pdf.subset_fonts()
dest=folder/'DISCO-SAGLU-Experiment-Report.pdf'
pdf.save(dest,garbage=4,deflate=True)
pdf.close()
doc=fitz.open(dest)
assert len(doc)==len(sections)
print(dest, len(doc), "pages", figpages, "figures")
