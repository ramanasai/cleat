import sys, os
out_dir = sys.argv[1]
INK="#0B1E33"; CREAM="#F3EBDD"; AMBER="#F5A524"; DIM="#24405C"
STEP=6
def in_cleat(x,y):
    u=(x-64)/52
    if abs(u)<=1:
        cy=45-10*u**2
        half=10*(1-u**2)**0.5+3.2
        if abs(y-cy)<=half: return True
    if 50<=y<=84 and abs(x-64)<=8+(y-50)*0.25: return True
    if 84<=y<=94 and abs(x-64)<=37: return True
    return False
def mark(ox=0, oy=0):
    s=[f'<rect x="{ox}" y="{oy}" width="128" height="128" rx="22" fill="{INK}"/>']
    for j in range(20):
        for i in range(20):
            x=7+i*STEP; y=7+j*STEP
            # keep the grid inside the rounded corners
            cx=min(max(x,22),106); cy_=min(max(y,22),106)
            if (x-cx)**2+(y-cy_)**2 > 16**2: continue
            X, Y = x+ox, y+oy
            if (i,j)==(10,10):   s.append(f'<circle cx="{X}" cy="{Y}" r="3.1" fill="{AMBER}"/>')
            elif (i,j)==(9,10): s.append(f'<circle cx="{X}" cy="{Y}" r="2" fill="none" stroke="{CREAM}" stroke-width="1.1"/>')
            elif in_cleat(x,y):  s.append(f'<circle cx="{X}" cy="{Y}" r="2.5" fill="{CREAM}"/>')
            else:                s.append(f'<circle cx="{X}" cy="{Y}" r="0.9" fill="{DIM}"/>')
    return "".join(s)
G={
'c':[".....",".....",".###.","#....","#....","#....",".###."],
'l':[".##..","..#..","..#..","..#..","..#..","..#..",".###."],
'e':[".....",".....",".###.","#...#","#####","#....",".###."],
'a':[".....",".....",".###.","....#",".####","#...#",".####"],
't':["..#..","..#..","#####","..#..","..#..","..#..","...##"],
}
def word(ox, oy, cell, on, off):
    s=[]; cols=6*5-1
    for r in range(9):          # one empty lattice row above and below the letters
        for c in range(cols+2):
            x=ox+c*cell; y=oy+r*cell
            gi, gc = divmod(c-1, 6)
            lit = 1<=r<=7 and 0<=c-1<cols and gc<5 and G["cleat"[gi]][r-1][gc]=="#"
            s.append(f'<circle cx="{x}" cy="{y}" r="{cell*0.4:.2f}" fill="{on}"/>' if lit
                     else f'<circle cx="{x}" cy="{y}" r="{cell*0.11:.2f}" fill="{off}"/>')
    return "".join(s)
def svg(w,h,body,title="cleat"):
    return f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" role="img" aria-label="{title}"><title>{title}</title>{body}</svg>\n'
open(os.path.join(out_dir,"logo.svg"),"w").write(svg(128,128,mark()))
cell=11; W=128+28+31*cell+8
for name,on,off in [("light",INK,"#C9D3DD"),("dark",CREAM,"#2E4A66")]:
    open(os.path.join(out_dir,f"logo-wordmark-{name}.svg"),"w").write(svg(W,128,mark()+word(128+28,20,cell,on,off)))
