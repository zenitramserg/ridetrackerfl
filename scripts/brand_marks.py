"""RideTrackerFL flamingo: every version of the mark, on a 100x100 grid."""
BG='#0E0E0E'; CORAL='#FF5B50'; WHITE='#FFFFFF'; INK='#141414'
DARK=dict(b=CORAL,h=WHITE,v=BG,g=BG,t=WHITE,ln=CORAL)       # on black
LIGHT=dict(b=CORAL,h=INK,v=WHITE,g=INK,t=INK,ln=CORAL)      # on white / cream
NECK='M17 140V106C17 82 58 90 57 73C56.5 62 47.5 58 48 44'
HEAD='M41 44C39 30 48 22 60 22C70 22 78 25 84.5 31.5C91 38 92.5 48 88.5 57C87 61 83.5 64 79.5 65C81 57 77.5 50.5 69.5 49C64 48 60 52 54 52.5C47 53 42 50 41 44Z'
TIP='M91 45.6C91.6 50 90.6 53.5 88.5 57C87 61 83.5 64 79.5 65C80.7 58.2 78.4 53.2 73.6 50.6Z'
LENS='M54 31.5L80.500 30.2C83.5 30.2 84.5 32.5 83.5 35C81.5 39.5 77 41.5 71.5 41.2C63 40.8 56 38 54 31.5Z'
GLINT='M62.5 38L67 32.8M67.5 39.2L73 32.6'
HELMET='M83 26C81 11 68 2.5 53.5 4C39 5.5 29 16 29.5 29C29.7 32.5 32 33.8 35.5 33.4L79 29.6C82 29.3 83.3 28.500 83 26Z'
VENTS='M37 25.500C38 18.5 42.5 13.5 49 11.5M49 24.8C50 18.8 54.5 14.8 61 13.4M61 23.6C62 20 65.5 17.6 71 17.2'
STRAP='M42.500 33C43.5 41 47 47 53 51.500'
def bird(c):
    return (f'<path d="{NECK}" fill="none" stroke="{c["b"]}" stroke-width="13.5"/><path d="{HEAD}" fill="{c["b"]}"/><path d="{TIP}" fill="{c["t"]}"/>'
     f'<path d="{LENS}" fill="{c["g"]}"/><path d="{GLINT}" stroke="{c["ln"]}" stroke-width="1.9" stroke-linecap="round" fill="none"/>'
     f'<path d="{HELMET}" fill="{c["h"]}"/><path d="{VENTS}" fill="none" stroke="{c["v"]}" stroke-width="4.2" stroke-linecap="round"/>'
     f'<path d="{STRAP}" fill="none" stroke="{c["g"]}" stroke-width="2.3"/>')
def small(c):
    """32px and under: bigger head, two fat vents, no strap, no glint."""
    return (f'<path d="{NECK}" fill="none" stroke="{c["b"]}" stroke-width="15" transform="translate(.9 0)"/><path d="{HEAD}" fill="{c["b"]}"/><path d="{TIP}" fill="{c["t"]}"/>'
     f'<path d="M52 31L82 30C86 30 86.500 34 85 37C82 42 76 43 70 42.500C61 41.500 54 38.500 52 31Z" fill="{c["g"]}"/>'
     f'<path d="{HELMET}" fill="{c["h"]}"/><path d="M42 25C43 19 48 14.500 54 13M59 24C60 20 64.500 17.500 70 17" fill="none" stroke="{c["v"]}" stroke-width="6" stroke-linecap="round"/>')
def place(inner,mode='icon'):
    t={'icon':'translate(-6 3) scale(1.03)','small':'translate(-23 5) scale(1.22)','safe':'translate(10 15) scale(.76)','avatar':'translate(5.5 10) scale(.85)','free':'translate(-14 -3.5) scale(1.04)'}[mode]
    return f'<g transform="{t}">{inner}</g>'
def mono(col,uid='k'):
    """One colour: lens, vents, strap and beak line are cut out."""
    return (f'<mask id="{uid}" maskUnits="userSpaceOnUse" x="0" y="0" width="110" height="110"><rect width="110" height="110" fill="#fff"/>'
     f'<path d="{LENS}" fill="#000"/><path d="{VENTS}" fill="none" stroke="#000" stroke-width="4.2" stroke-linecap="round"/><path d="{STRAP}" fill="none" stroke="#000" stroke-width="2.4"/>'
     f'<path d="M35 34.500L84 30.200" stroke="#000" stroke-width="2.2"/><path d="M92 44.800L72.500 50.800" stroke="#000" stroke-width="2.4"/></mask>'
     f'<g mask="url(#{uid})"><path d="{NECK}" fill="none" stroke="{col}" stroke-width="13.5"/><path d="{HEAD}" fill="{col}"/><path d="{HELMET}" fill="{col}"/></g>')
def svg(inner,bg=None,size=100,r=0):
    return f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 100 100" width="{size}" height="{size}">'+(f'<rect width="100" height="100" rx="{r}" fill="{bg}"/>' if bg else '')+inner+'</svg>'
