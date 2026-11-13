# /// script
# requires-python = ">=3.11"
# dependencies = ["reportlab==4.4.10", "pypdf==6.7.5"]
# ///
"""Build the English experiment report from archived measurements (no DB execution)."""
from pathlib import Path
import json
import math
from xml.sax.saxutils import escape

from reportlab.pdfgen import canvas
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, PageBreak, Preformatted, Flowable, KeepTogether
from reportlab.lib import colors
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.lib.enums import TA_LEFT
from reportlab.lib.pagesizes import A4
from pypdf import PdfReader

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
OUT = ROOT / 'output/pdf/ultraverse_market_demo_report.pdf'
R = json.loads((HERE / 'results/full.json').read_text())
T = R['timings_wall_seconds']
COMBINED = T['combined-prepare'] + T['combined-replay']
COLUMN = T['column-prepare'] + T['column-replay']
SETUP = T['statelogd'] + T['make-cluster']
FULL = T['full']
W, H = A4
MARGIN = 44
CW = W - 2 * MARGIN
NAVY = colors.HexColor('#15324D')
TEAL = colors.HexColor('#007F80')
INK = colors.HexColor('#233344')
MUTED = colors.HexColor('#56697A')
PALE = colors.HexColor('#EDF5F6')
LINE = colors.HexColor('#DCE4EB')
COPPER = colors.HexColor('#A85B36')

for name, path in [('Body', '/usr/share/fonts/truetype/lato/Lato-Regular.ttf'),
                   ('Bold', '/usr/share/fonts/truetype/lato/Lato-Bold.ttf'),
                   ('Italic', '/usr/share/fonts/truetype/lato/Lato-Italic.ttf'),
                   ('Mono', '/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf')]:
    pdfmetrics.registerFont(TTFont(name, path))
pdfmetrics.registerFontFamily('Body', normal='Body', bold='Bold', italic='Italic', boldItalic='Bold')
S = {
    'title': ParagraphStyle('title', fontName='Bold', fontSize=29, leading=33, textColor=NAVY, spaceAfter=14),
    'subtitle': ParagraphStyle('subtitle', fontName='Body', fontSize=13, leading=19, textColor=MUTED, spaceAfter=14),
    'h1': ParagraphStyle('h1', fontName='Bold', fontSize=21, leading=26, textColor=NAVY, spaceAfter=13),
    'h2': ParagraphStyle('h2', fontName='Bold', fontSize=12.2, leading=16, textColor=TEAL, spaceBefore=12, spaceAfter=6),
    'body': ParagraphStyle('body', fontName='Body', fontSize=10.2, leading=14.5, textColor=INK, spaceAfter=8),
    'small': ParagraphStyle('small', fontName='Body', fontSize=8.5, leading=11.7, textColor=MUTED, spaceAfter=6),
    'cell': ParagraphStyle('cell', fontName='Body', fontSize=9, leading=12, textColor=INK),
    'head': ParagraphStyle('head', fontName='Bold', fontSize=9, leading=12, textColor=colors.white),
    'code': ParagraphStyle('code', fontName='Mono', fontSize=8, leading=11, textColor=INK,
                           backColor=colors.HexColor('#F3F6F8'), borderPadding=10, spaceBefore=6, spaceAfter=10),
}

def p(text, style='body'):
    return Paragraph(text, S[style])

def head(text):
    return p(text, 'h2')

def code(text):
    return Preformatted(text.strip('\n'), S['code'])

def table(headers, rows, widths):
    data = [[p(escape(str(v)), 'head') for v in headers]]
    data += [[p(str(v), 'cell') for v in row] for row in rows]
    obj = Table(data, colWidths=widths, repeatRows=1, hAlign='LEFT')
    obj.setStyle(TableStyle([
        ('BACKGROUND', (0, 0), (-1, 0), NAVY),
        ('ROWBACKGROUNDS', (0, 1), (-1, -1), [colors.white, colors.HexColor('#F3F6F8')]),
        ('VALIGN', (0, 0), (-1, -1), 'TOP'),
        ('LEFTPADDING', (0, 0), (-1, -1), 8), ('RIGHTPADDING', (0, 0), (-1, -1), 8),
        ('TOPPADDING', (0, 0), (-1, -1), 7), ('BOTTOMPADDING', (0, 0), (-1, -1), 7),
        ('LINEBELOW', (0, -1), (-1, -1), .5, LINE),
    ]))
    return obj

def note(title, text):
    obj = Table([[p(title, 'h2')], [p(text)]], colWidths=[CW])
    obj.setStyle(TableStyle([('BACKGROUND', (0,0),(-1,-1),PALE),('BOX',(0,0),(-1,-1),.5,LINE),
        ('LEFTPADDING',(0,0),(-1,-1),12),('RIGHTPADDING',(0,0),(-1,-1),12),
        ('TOPPADDING',(0,0),(-1,0),3),('BOTTOMPADDING',(0,-1),(-1,-1),5)]))
    return obj

class BenchChart(Flowable):
    def __init__(self):
        super().__init__(); self.width=CW; self.height=231
    def draw(self):
        c=self.canv
        for y,title,vals,maxv,fmt in [
            (208,'Executed CALL transactions',[163006,159006,37],170000,lambda v:f'{v:,}'),
            (92,'Operation wall time (seconds)',[FULL,COLUMN,COMBINED],1000,lambda v:f'{v:,.1f} s')]:
            c.setFillColor(NAVY);c.setFont('Bold',10);c.drawString(0,y,title)
            for i,(label,v,col) in enumerate(zip(['Full sequential','Row pruning disabled','Column + row'],vals,[MUTED,COPPER,TEAL])):
                yy=y-25-26*i
                c.setFillColor(INK);c.setFont('Body',9);c.drawString(0,yy+2,label)
                c.setFillColor(col);c.rect(125,yy,max(1,v/maxv*275),13,fill=1,stroke=0)
                c.setFont('Bold',9);c.drawString(407,yy+2,fmt(v))
        c.setFont('Body',8);c.setFillColor(MUTED)
        c.drawString(125,0,'Linear bar scales, each starting at zero; exact values are labeled.')

class DependencyDiagram(Flowable):
    def __init__(self):
        super().__init__();self.width=CW;self.height=140
    def draw(self):
        c=self.canv
        def box(x,y,w,h,label,fill=PALE):
            c.setFillColor(fill);c.setStrokeColor(LINE);c.roundRect(x,y,w,h,5,fill=1,stroke=1)
            para=p(label,'cell');_,ph=para.wrap(w-16,h-10);para.drawOn(c,x+8,y+(h-ph)/2)
        box(0,82,135,48,'<b>Remove GID 0</b><br/>market.price, segment 1')
        box(175,82,148,48,'<b>35 settlement CALLs</b><br/>Read price; write amount')
        box(363,82,144,48,'<b>1 revenue CALL</b><br/>Read amounts; write sums')
        box(175,9,332,45,'<b>1 additional reconstruction CALL</b><br/>CopyMarketVolume(1) preserves another column.')
        c.setStrokeColor(TEAL);c.setFillColor(TEAL)
        for x1,x2 in [(135,175),(323,363)]:
            c.line(x1,106,x2-6,106)
            path=c.beginPath();path.moveTo(x2-6,109);path.lineTo(x2,106);path.lineTo(x2-6,103);path.close();c.drawPath(path,fill=1,stroke=0)
        c.setDash(3,3);c.line(67,82,67,31);c.line(67,31,175,31);c.setDash()

pages=[]
def page(title, evidence, content):
    pages.append([p(title,'h1'),*content,Spacer(1,8),p('Evidence: '+evidence,'small')])

pages.append([
    p('NATIVE MYSQL EXPERIMENT  |  13 NOVEMBER 2026','small'),Spacer(1,13),
    p('Ultraverse<br/>Retroactive Settlement<br/>Experiment','title'),
    p('CALL construction, dependency pruning, correctness, and measured runtime on marketDataGen observations.','subtitle'),
    note('Measured outcome',f'<b>163,006 replay CALLs became 37.</b> Combined preparation and replay took <b>{COMBINED:.3f} seconds</b>, versus <b>{FULL:.3f} seconds</b> for the full sequential baseline. Every column of all 163,006 business rows matched the corrected oracle.'),
    Spacer(1,16),
    table(['Metric','Observed result'],[
        ['CALL reduction','99.9773% relative to full replay'],
        ['Operation-time ratio',f'{FULL/COMBINED:.1f}x faster at the stated operation boundary'],
        ['Contribution of column analysis','4,000 independent reporting CALLs excluded'],
        ['Additional contribution of row analysis','158,969 column-related, other-row CALLs excluded'],
        ['Correctness','Five business tables; zero row/column mismatches'],
        ['Environment','Local Ultraverse binaries and MySQL 8.4.13; no Docker'],
    ],[185,CW-185]),
    head('What this experiment demonstrates'),
    p('An incorrect committed price update is removed from history. SQL procedures reread the corrected database price, recompute monetary settlements, and refresh dependent totals. Row clustering restricts this work to the affected market segment.'),
    head('What it does not demonstrate'),
    p('Observed trade quantities remain fixed. This is not a replay of the complete Python simulator, and does not establish independent markets under production, demand, allocation, rice substitution, or weather changes. Hash-Jumper was not used.'),
    p('The row-pruning-disabled comparison was slower than full sequential replay. Initial analysis costs, conservative reconstruction, the GC fix, and oracle reuse are disclosed in the following pages.','small'),
    p('Evidence: [E1] archived full-run measurements; [E4] selected CALLs; [E6] provenance.','small')
])

page('1. From observations to a SQL workload','[E1], [E2], [E3], [E6]',[
    p('The source is simulation.duckdb, read through a read-only DuckDB connection. The full selection covers steps 0-999. Its checksum was unchanged after the experiment. The graph CSV exports were excluded because they describe a different simulation run.'),
    table(['MySQL table','Rows','Purpose and relationship'],[
        ['market','4,000','Observed price/volume and (step, market, rice type); PK segment_id.'],
        ['producer_settlement','51,006','Fixed sold quantity and calculated amount; FK segment_id to market.'],
        ['consumer_settlement','100,000','Observed purchased quantity and calculated amount; FK to market.'],
        ['revenue','4,000','Producer/consumer amount totals per segment; PK/FK to market.'],
        ['volume_stats','4,000','Independent volume-reporting control; PK but no configured cluster key or FK.'],
    ],[140,53,CW-193]),
    head('Stable identifiers'),
    p('Sort markets by (step, market_id, rice_type), then number segments from 1. Sort producer and consumer records separately by that tuple and agent ID, then number each table\'s trades from 1. Segment 1 is step 0, market M1, high-grade rice. The configured key is market.segment_id; FK resolution maps the settlement and revenue tables to it.'),
    head('Quantity derivation'),
    code('producer_quantity = production * market.volume_traded\n                    / market.total_supply\n# If total_supply is zero, producer_quantity is zero.\nconsumer_quantity = consumer_state.actual_quantity'),
    p('This freezes observed allocations before the price correction. Original Python revenue/expenditure values are not copied into output columns. They are recomputed by MySQL.'),
    head('Numeric model and initial state'),
    p('Convert inputs with Decimal(str(value)); round to six places using ROUND_HALF_UP. Producer quantity derivation also uses Decimal before rounding. Store prices/quantities as DECIMAL(20,6), amounts as DECIMAL(26,6), and totals as DECIMAL(30,6). MySQL computes ROUND(quantity * price, 6).'),
    p('All input rows exist in the initial backup. Calculated amount, total, volume_copy, and doubled_volume outputs initially contain NULL. This makes the backup a reproducible pre-workload state and ensures initial calculations produce row changes. The model does not claim bitwise equality with the source DOUBLE outputs.')
])

page('2. Building the ordered CALL history','[E2], [E3], [E4]',[
    p('The runner constructs the list from the converted rows, writes scenario.sql, and executes each entry in its own transaction. The full workload is ordered by procedure family, not by interleaving all operations for each segment.'),
    table(['Procedure','CALLs','Full-run GIDs'],[
        ['SetMarketPrice','1','0'],['SettleProducer','51,006','1-51,006'],['SettleConsumer','100,000','51,007-151,006'],
        ['RefreshRevenue','4,000','151,007-155,006'],['RefreshVolumeStats','4,000','155,007-159,006'],
        ['CopyMarketVolume','4,000','159,007-163,006'],['Total','163,007','0-163,006'],
    ],[210,85,CW-295]),
    head('Generation logic'),
    code('calls = [("SetMarketPrice", [1, original_price + 10])]\nfor trade in producer_rows:\n    calls.append(("SettleProducer", [trade.id, trade.segment_id]))\nfor trade in consumer_rows:\n    calls.append(("SettleConsumer", [trade.id, trade.segment_id]))\nfor procedure in ["RefreshRevenue", "RefreshVolumeStats",\n                  "CopyMarketVolume"]:\n    for segment_id in all_segment_ids:\n        calls.append((procedure, [segment_id]))'),
    head('Transaction unit'),
    code('START TRANSACTION;\nCALL SettleProducer(1, 1);\nCOMMIT;'),
    p('Counts throughout this report are CALL transactions/GIDs, not inner SQL statements. GIDs start at zero. The supplied full run has one CALL per state-log transaction, verified against the generated sequence.'),
    note('The retroactive target','The injected CALL is SetMarketPrice(1, 128.480634). Rollback removes GID 0 from replay; it does not append a new compensating price update. The initial backup already contains the correct price, 118.480634.'),
    p('With --prefix-call, an existing independent CopyMarketVolume CALL is moved before the target. It is not duplicated: a no-op UPDATE can lack an independent XID in this binlog/hint path.','small')
])

page('3. SQL procedures: price and settlements','[E2], [E3], [E5]',[
    p('Procedure declarations below are the implemented business logic. DELIMITER wrappers and generated hint INSERTs are omitted for readability. The price and quantity reads occur inside SQL; precomputed monetary results are never passed to settlement CALLs.'),
    code('CREATE PROCEDURE SetMarketPrice(\n    IN p_segment INT, IN p_price DECIMAL(20,6))\nBEGIN\n    UPDATE market SET price = p_price\n    WHERE segment_id = p_segment;\nEND'),
    code('CREATE PROCEDURE SettleProducer(\n    IN p_trade INT, IN p_segment INT)\nBEGIN\n    DECLARE v_price DECIMAL(20,6);\n    SELECT price INTO v_price FROM market\n    WHERE segment_id = p_segment;\n    UPDATE producer_settlement\n    SET amount = ROUND(quantity * v_price, 6)\n    WHERE trade_id = p_trade AND segment_id = p_segment;\nEND'),
    code('CREATE PROCEDURE SettleConsumer(\n    IN p_trade INT, IN p_segment INT)\nBEGIN\n    DECLARE v_price DECIMAL(20,6);\n    SELECT price INTO v_price FROM market\n    WHERE segment_id = p_segment;\n    UPDATE consumer_settlement\n    SET amount = ROUND(quantity * v_price, 6)\n    WHERE trade_id = p_trade AND segment_id = p_segment;\nEND'),
    head('Concrete recomputation'),
    p('Producer trade 1 (P000, segment 1) has a fixed quantity of 0.285059. With the incorrect price its amount is 36.624561. Omitting the bad price CALL makes the same procedure read 118.480634 and write 33.773971. No Python settlement formula is executed during SQL replay.'),
    p('The WHERE clause includes both trade_id and segment_id. The former identifies the row; the latter exposes the market-segment relationship used by the clustering/FK machinery. This is a conservative segment-level dependency, not a proof that every selected CALL changes its final value.')
])

page('4. SQL procedures: transitivity and controls','[E2], [E3], [E4]',[
    code('CREATE PROCEDURE RefreshRevenue(IN p_segment INT)\nBEGIN\n    DECLARE v_producer DECIMAL(30,6);\n    DECLARE v_consumer DECIMAL(30,6);\n    SELECT COALESCE(SUM(amount), 0) INTO v_producer\n    FROM producer_settlement WHERE segment_id = p_segment;\n    SELECT COALESCE(SUM(amount), 0) INTO v_consumer\n    FROM consumer_settlement WHERE segment_id = p_segment;\n    UPDATE revenue\n    SET producer_amount = v_producer,\n        consumer_amount = v_consumer\n    WHERE segment_id = p_segment;\nEND'),
    p('This procedure makes transitivity observable: price affects settlement amounts, and those amounts affect the revenue row. Merely importing already calculated totals would not expose this SQL dependency or allow the totals to be recomputed during replay.'),
    code('CREATE PROCEDURE RefreshVolumeStats(IN p_segment INT)\nBEGIN\n    UPDATE volume_stats\n    SET doubled_volume = observed_volume * 2\n    WHERE segment_id = p_segment;\nEND\n\nCREATE PROCEDURE CopyMarketVolume(IN p_segment INT)\nBEGIN\n    UPDATE market SET volume_copy = volume\n    WHERE segment_id = p_segment;\nEND'),
    p('<b>RefreshVolumeStats</b> is an independent-column control. Its input and output columns are unrelated to the price/settlement chain, and the table has no recognized cluster-key items. The measured exclusion therefore comes from the column-analysis branch. Doubling volume is a test/reporting calculation, not a market model.'),
    p('<b>CopyMarketVolume</b> tests a different case: an independent-column write on the same keyed row. The target segment\'s CALL must be retained for the current whole-row replacement path. Its inclusion prevents a valid volume_copy value from being erased by the reconstructed row.'),
    head('Procedure-hint instrumentation'),
    p('procpatcher appends a BLACKHOLE-table INSERT carrying callid, procname, args, and vars. Unpatched definitions are saved in procdef/. statelogd reconstructs the CALL and combines procedure analysis with recorded event dependencies. The runner verifies essential price and amount reads in the generated state log.')
])

page('5. How dependencies reduce the replay set','[E1], [E3], [E4], [E7]',[
    DependencyDiagram(),
    head('Column and row information answer different questions'),
    p('Column analysis determines whether the transaction accesses data written by the evolving taint set. Row clustering refines column overlap using segment keys and FK relationships. A settlement for segment 2 reads the same price column as a settlement for segment 1, but it need not be replayed for this fixed-quantity segment-1 correction.'),
    table(['Actual planner decision','CALLs','Interpretation'],[
        ['Column-unrelated; no key items','4,000','Skip independent volume_stats computations.'],
        ['Column-related; row-unrelated','158,969','Skip work outside the target row cluster.'],
        ['Column-related; row-related','36','8 producer + 27 consumer + 1 aggregate.'],
        ['Column-unrelated; reconstruction','1','Keep CopyMarketVolume(1).'],
        ['Removed target','1','GID 0 is omitted, not replayed.'],
    ],[208,55,CW-263]),
    head('Selection arithmetic'),
    code('163,007 original CALLs - 1 removed target = 163,006\n163,006 - 4,000 column exclusions = 159,006\n159,006 - 158,969 row exclusions = 37 selected CALLs'),
    p('The selected full-run GIDs are 1-8 (producer settlements), 51,007-51,033 (consumer settlements), 151,007 (revenue), and 159,007 (volume-copy reconstruction). The runner checks this exact set rather than accepting the count alone.'),
    note('Not a strict column-AND-row minimum','The planner can select a column-unrelated candidate through the row reconstruction fallback, and it propagates column-related writes before the final row verdict. The ablation disables row pruning only for column-related candidates. It does not remove the existing reconstruction fallback.'),
    p('The column control resides in a separate reporting table. These measurements do not establish arbitrary same-table, same-row, different-column minimal replay.','small')
])

page('6. Experimental workflow and controls','[E1], [E3], [E6]',[
    table(['Stage','What actually happens'],[
        ['1. Isolated database','Start a local MySQL 8.4.13 instance with a separate data directory, socket, and free port. Use native build/src tools.'],
        ['2. Initial snapshot','Load converted input rows and NULL results, create patched procedures, and dump initial.sql.'],
        ['3. Corrupted history','Execute the generated CALL list, including the bad price change, and dump latest.sql. Freeze an index for the workload binlog.'],
        ['4. Analysis artifacts','Run statelogd; decode and validate CALLs and essential column reads; build clusters and indexes.'],
        ['5. Full oracle','Replay every CALL except the target from initial.sql into an intermediate DB. Independently verify all formulas.'],
        ['6. Selective comparisons','Restore latest.sql before each mode; prepare a rollback plan; replay it; apply replace queries; compare all business data with the oracle.'],
        ['7. Preserve evidence','Save counts, decisions, selected GIDs, differences, timings, and correction examples; shut down only the experiment server.'],
    ],[104,CW-104]),
    head('Three execution modes'),
    p('<b>Full:</b> full-replay:rollback=0 runs sequentially. <b>Column comparison:</b> disableRowPruning=true keeps column analysis and reconstruction fallback but bypasses row pruning for related candidates. <b>Combined:</b> the default planner uses both analyses. Selective runs use four replay workers in the full dataset.'),
    head('Applying corrected state'),
    p('Selective replay loads the initial backup into an intermediate database, executes the planned CALLs, and applies generated DELETE/REPLACE statements for target-key rows. FK-based projections include market, both settlement tables, and revenue. Independent volume_stats results remain in the source DB and are still checked against the oracle.'),
    head('Oracle reuse after the GC fix'),
    p('The first long column-comparison replay encountered pathological GC cost. The completed full oracle was preserved. After fixing GC, --resume reused the same input/statelog and oracle, restored the corrupted source snapshot, regenerated clustering, and reran both selective modes and every comparison. Full replay does not use RowGraph. Failed/debugging attempts are preserved separately and are not included in successful-operation durations.')
])

page('7. Measured results','[E1], [E4], [E5]',[
    BenchChart(),Spacer(1,10),
    table(['Mode','Replay CALLs','Wall time','DB mismatches'],[
        ['Full sequential','163,006',f'{FULL:.3f} s','Oracle'],
        ['Row pruning disabled','159,006',f'{COLUMN:.3f} s','0'],
        ['Column + row','37',f'{COMBINED:.3f} s','0'],
    ],[182,88,105,CW-375]),
    p('Selective wall times include preparation and the replay process. The full baseline includes producing the corrected intermediate DB, but not a manual database replacement/rename. Both selective modes include applying their generated replacement queries. These operation boundaries must accompany any speedup claim.','small'),
    head('Actual business-value changes'),
    table(['Value in segment 1','Corrupted','Corrected'],[
        ['Price','128.480634','118.480634'],
        ['Producer trade 1 amount','36.624561','33.773971'],
        ['Producer total','357.477064','329.653644'],
        ['Consumer total','357.477064','329.653644'],
    ],[235,136,CW-371]),
    p('Eight producer amounts and five consumer amounts change. The selected set still includes 27 consumer CALLs because the analysis conservatively tracks dependencies even when a zero quantity leaves the result unchanged. The revenue row and market price also change; the independent volume_stats table does not.'),
    note('Interpret the faster path correctly',f'Combined analysis removes 99.9773% of replay CALLs and completes in {FULL/COMBINED:.1f}x less operation time in this single local measurement. The gain comes primarily from avoiding unrelated replay work; it is not a measured claim about parallel scaling or Hash-Jumper.')
])

page('8. Why execution time falls','[E1], [E3], [E7]',[
    p('The price correction affects one segment. After excluding unrelated reporting columns and other segments, the scheduler executes only 35 settlement CALLs, one aggregate, and one reconstruction CALL. This avoids most SQL executions, transaction commits, and replay-graph work that would otherwise occur.'),
    table(['Measured component','Column comparison','Combined'],[
        ['Prepare process wall time',f'{T["column-prepare"]:.3f} s',f'{T["combined-prepare"]:.3f} s'],
        ['Replay process wall time',f'{T["column-replay"]:.3f} s',f'{T["combined-replay"]:.3f} s'],
        ['Total operation wall time',f'{COLUMN:.3f} s',f'{COMBINED:.3f} s'],
        ['Internal replay-phase report','875.318 s','0.207 s'],
        ['Backup load within replay','2.219 s','1.935 s'],
    ],[239,134,CW-373]),
    p('The internal phase and backup rows are submeasurements, not additional charges on top of replay process time. The 0.207-second internal phase is not the end-to-end operation: process-level time also includes startup, backup restoration, GC shutdown waiting, and applying results.'),
    head('Why the column comparison is slower'),
    p('Column exclusion removes only 4,000 of 163,006 eligible CALLs, approximately 2.45%. Almost all settlement work still traverses the replay graph. Its management overhead outweighs this modest reduction, yielding 890.505 seconds versus 403.913 seconds for the simple sequential baseline. This experiment therefore does not support a claim that column pruning alone improves wall time.'),
    head('Setup costs must remain visible'),
    table(['Separate work','Wall time'],[
        ['Initial execution of the original workload',f'{T["workload"]:.3f} s'],
        ['Statelog generation',f'{T["statelogd"]:.3f} s'],
        ['Cluster/index construction',f'{T["make-cluster"]:.3f} s'],
        ['Corrupted-state restore before column comparison',f'{T["restore-column"]:.3f} s'],
        ['Corrupted-state restore before combined mode',f'{T["restore-combined"]:.3f} s'],
    ],[365,CW-365]),
    p(f'If the statelog and cluster must also be built, combined processing is {SETUP+COMBINED:.3f} seconds (about 64.4 seconds), excluding initial history generation and comparison-only restores. The 23.2x operation ratio must not be reused unchanged for this broader boundary.'),
    p('Approximately 10 seconds of GC thread shutdown waiting remains in the combined replay process. No isolated measurement separates parallel-worker benefit, cache effects, or GC-fix speedup. Results are single local runs, not repeated trials or latency distributions.','small')
])

page('9. Correctness, fixes, and limits','[E1], [E3], [E5], [E7], [E8]',[
    table(['Business table','Rows compared','Mismatches'],[
        ['market','4,000','0'],['producer_settlement','51,006','0'],['consumer_settlement','100,000','0'],
        ['revenue','4,000','0'],['volume_stats','4,000','0'],['Total','163,006','0'],
    ],[285,120,CW-405]),
    p('Verification compares the complete PK set and every stored column, including NULLs and missing/extra rows. It also checks each amount against quantity x corrected price, both sums against their component amounts, and both volume controls. It checks exact selected GIDs and actual execution counts, including pre-replay.'),
    head('Two implementation problems found and corrected'),
    p('<b>Procedure column extraction.</b> SELECT price INTO and aggregate input columns were missing from procedure-level reads; UPDATE right-hand identifiers could be classified as writes. Reusing QueryEventBase\'s DML column visitor restored these dependencies. Regression tests check price/amount reads and read-only UPDATE source columns. A passing state comparison alone had not exposed the omission because row fallback conservatively replayed the work.'),
    p('<b>Long-running graph GC.</b> The original column replay stopped making practical progress after roughly 4,225 CALLs. Debugger stacks showed repeated linked-list incidence erasure while workers waited on the graph lock. RowGraph now uses setS adjacency to deduplicate edges and reduce searches, retaining listS vertices for stable IDs. A 1,500-node dense-graph test removed 1,498 completed nodes in about 0.33 seconds and verified surviving order.'),
    head('Additional checks'),
    p('All 16 CTest suites passed. The two-step fixture reproduced 304 / 296 / 37 main replay CALLs. A one-worker prefix fixture reproduced 304 / 295 / 37 main CALLs, plus one pre-replay CALL in each selective mode: total executed counts 304 / 296 / 38. Both fixtures matched every business table.'),
    head('Limits on the conclusions'),
    p('Only this fixed-quantity settlement model is demonstrated. The independent reporting control is on a separate table; same-row independent updates can still require reconstruction. Procedure variables may appear as conservative synthetic columns, and conditional row analysis remains limited. No-op CALL logging has a known XID limitation. Hash-Jumper is disconnected. This is not a proof of correctness for arbitrary stored procedures, arbitrary retroactive edits, or full market-simulator replay.')
])

page('10. Reproduction and evidence map','[E1]-[E8]',[
    p('From the repository root, with MySQL server/client, mysqldump, protoc, Go, uv, and the native build available:'),
    code('cmake --build build -j4\nctest --test-dir build --output-on-failure --timeout 120 -j2\nuv run scripts/market_demo/run.py --steps 2 \\\n  --output /tmp/market-demo-small\nuv run scripts/market_demo/run.py --steps 0 \\\n  --output /tmp/market-demo-full'),
    p('Use a new, short output path. --steps 0 selects the entire DuckDB dataset; --steps N selects step &lt; N. --prefix-call tests pre-replay; --threads defaults to four. --resume requires a stopped run with an intact MySQL data directory and completed full oracle.'),
    table(['Artifact / component','Role'],[
        ['run.py','Server lifecycle, input conversion/loading, CALL generation, native tool invocation, full/ablation/combined replay, verification.'],
        ['schema.sql / procedures.sql','Persistent table model and the six business procedures. procpatcher adds hints; procdef/ keeps raw definitions.'],
        ['scenario.sql / input.json','Ordered transaction history; source selection, counts, and checksum.'],
        ['initial.sql / latest.sql','Shared initial backup and corrupted final snapshot used before each comparison.'],
        ['transactions.jsonl / *-selected.json','Observed CALL/GID/column sets and actual replay selections.'],
        ['results.json / *-diff.json','Measured counts/times and exhaustive table-comparison results.'],
    ],[178,CW-178]),
    head('Repository evidence references'),
    p('All paths below are relative to scripts/market_demo/. They are primary local artifacts for this report, not external literature.','small'),
    p('<b>[E1]</b> results/full.json: full-run counts, decisions, times, and table comparisons.<br/>'
      '<b>[E2]</b> schema.sql and procedures.sql: exact data model and SQL logic.<br/>'
      '<b>[E3]</b> run.py: conversion, workload order, native commands, and checks.<br/>'
      '<b>[E4]</b> results/full-selected.json: all 37 selected GIDs and CALLs.<br/>'
      '<b>[E5]</b> results/full-correction.json: actual before/after values.<br/>'
      '<b>[E6]</b> results/provenance.json: native version, source/binary hashes, run paths, oracle reuse.<br/>'
      '<b>[E7]</b> results/column-extraction-regression.json, gc-before-fix-backtrace.txt, gc-test.txt: defect evidence and GC regression.<br/>'
      '<b>[E8]</b> results/small.json, prefix.json, ctest.txt: small/prefix and native-test evidence.','small'),
    p('Raw full-run SQL, binlogs, statelog, plans, and successful/failed logs were retained at /tmp/uv-market-full-01. Compact results remain in the repository even if temporary run directories are later removed.','small'),
    p('Input SHA-256:<br/>'+R['input']['sha256'][:32]+'<br/>'+R['input']['sha256'][32:],'small'),
    p('The source snapshot is a modified working tree; the recorded Git HEAD alone is not the tested source state. This document describes recorded measurements and does not rerun the benchmark.','small')
])

TOTAL=len(pages)
def decorate(c, doc):
    c.saveState()
    c.setFillColor(TEAL);c.rect(0,H-8,W,8,fill=1,stroke=0)
    if doc.page>1:
        c.setFillColor(MUTED);c.setFont('Bold',8)
        c.drawString(MARGIN,H-29,'ULTRAVERSE  /  NATIVE MARKET SETTLEMENT EXPERIMENT')
    c.setStrokeColor(LINE);c.line(MARGIN,36,W-MARGIN,36)
    c.setFillColor(MUTED);c.setFont('Body',8)
    c.drawString(MARGIN,23,'Recorded experiment: 13 November 2026')
    c.drawRightString(W-MARGIN,23,f'{doc.page} / {TOTAL}')
    c.restoreState()

OUT.parent.mkdir(parents=True,exist_ok=True)
flow=[]
for i, content in enumerate(pages):
    if i: flow.append(PageBreak())
    flow.extend(content)
doc=SimpleDocTemplate(str(OUT),pagesize=A4,rightMargin=MARGIN,leftMargin=MARGIN,topMargin=47,bottomMargin=48,
                      title='Ultraverse Retroactive Settlement Experiment',author='Ultraverse experiment documentation',
                      subject='CALL construction, dependency analysis, correctness, and runtime measurements')
doc.build(flow,onFirstPage=decorate,onLaterPages=decorate)
reader=PdfReader(OUT)
assert len(reader.pages)==TOTAL, f'Expected {TOTAL} designed pages, got {len(reader.pages)}; inspect overflow'
for i,pg in enumerate(reader.pages,1):
    text=pg.extract_text()
    assert text and len(text)>100, f'Empty page {i}'
print(f'Created {OUT} ({TOTAL} pages)')
