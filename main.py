import asyncio, html, json, logging, os, re, time, uuid
from datetime import date, datetime, timedelta
from pathlib import Path
import boto3
from botocore.client import Config
from botocore.exceptions import ClientError
from fastapi import FastAPI, Form, HTTPException
from fastapi.responses import HTMLResponse, RedirectResponse
from pydantic import BaseModel, Field
from sqlalchemy import create_engine, Column, Integer, String, DateTime, Date, Text, ForeignKey, UniqueConstraint, and_, or_, text
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import declarative_base, sessionmaker

logging.basicConfig(level=logging.INFO)
log=logging.getLogger("maatram")
DB=os.getenv("DATABASE_URL","sqlite:///./maatram-local.db")
S3_INTERNAL=os.getenv("S3_ENDPOINT_INTERNAL","http://localhost:8333")
S3_PUBLIC=os.getenv("S3_PUBLIC_ENDPOINT","http://localhost:8333").rstrip("/")
ACCESS=os.getenv("S3_ACCESS_KEY"); SECRET=os.getenv("S3_SECRET_KEY")
BUCKET=os.getenv("S3_BUCKET","student-documents"); MAX_BYTES=int(os.getenv("MAX_UPLOAD_BYTES","10485760"))
CONSUMER="notification-preview"
engine=create_engine(DB,pool_pre_ping=True,pool_recycle=1800)
Session=sessionmaker(bind=engine,autoflush=False,expire_on_commit=False)
Base=declarative_base(); app=FastAPI(title="Maatram Student Lifecycle")
def now(): return datetime.utcnow()
def esc(v): return html.escape(str(v or ""))

class Person(Base):
    __tablename__="people"
    id=Column(Integer,primary_key=True); name=Column(String(160),nullable=False); email=Column(String(240),unique=True,nullable=False)
class Cycle(Base):
    __tablename__="cycles"
    id=Column(Integer,primary_key=True); year=Column(Integer,unique=True,nullable=False); label=Column(String(40),nullable=False); opens=Column(DateTime,nullable=False); closes=Column(DateTime,nullable=False)
class Upload(Base):
    __tablename__="uploads"
    id=Column(String(36),primary_key=True); object_key=Column(String(400),unique=True,nullable=False); filename=Column(String(255),nullable=False); content_type=Column(String(120),nullable=False); size=Column(Integer,nullable=False); status=Column(String(24),default="PENDING"); created=Column(DateTime,default=now)
class Application(Base):
    __tablename__="applications"
    __table_args__=(UniqueConstraint("person_id","cycle_id",name="uq_person_cycle"),)
    id=Column(Integer,primary_key=True); person_id=Column(Integer,ForeignKey("people.id"),nullable=False); cycle_id=Column(Integer,ForeignKey("cycles.id"),nullable=False); document_upload_id=Column(String(36),ForeignKey("uploads.id")); status=Column(String(24),nullable=False); answer=Column(Text,default=""); submitted=Column(DateTime)
class Student(Base):
    __tablename__="students"
    id=Column(Integer,primary_key=True); person_id=Column(Integer,ForeignKey("people.id"),unique=True,nullable=False); cycle_id=Column(Integer,ForeignKey("cycles.id"),nullable=False); created=Column(DateTime,default=now)
class Career(Base):
    __tablename__="career_history"
    id=Column(Integer,primary_key=True); person_id=Column(Integer,ForeignKey("people.id"),nullable=False,index=True); company=Column(String(200),nullable=False); company_key=Column(String(200),nullable=False,index=True); role=Column(String(160),nullable=False); source=Column(String(24),nullable=False); start_date=Column(Date,nullable=False); end_date=Column(Date)
class Event(Base):
    __tablename__="event_log"
    id=Column(Integer,primary_key=True,autoincrement=True); idempotency_key=Column(String(80),unique=True,nullable=False); kind=Column(String(100),nullable=False,index=True); aggregate=Column(String(100),nullable=False); aggregate_id=Column(String(80),nullable=False); payload=Column(Text,nullable=False); recorded=Column(DateTime,default=now,index=True)
class Receipt(Base):
    __tablename__="event_receipts"
    __table_args__=(UniqueConstraint("consumer","event_id",name="uq_consumer_event"),)
    id=Column(Integer,primary_key=True); consumer=Column(String(80),nullable=False); event_id=Column(Integer,ForeignKey("event_log.id"),nullable=False); processed=Column(DateTime,default=now)
class Bookmark(Base):
    __tablename__="worker_bookmarks"
    id=Column(Integer,primary_key=True); consumer=Column(String(80),unique=True,nullable=False); event_id=Column(Integer,default=0); updated=Column(DateTime,default=now)
class Outbox(Base):
    __tablename__="notification_outbox"
    id=Column(Integer,primary_key=True); event_id=Column(Integer,ForeignKey("event_log.id"),unique=True,nullable=False); recipient=Column(String(240),nullable=False); preview=Column(String(240),nullable=False); created=Column(DateTime,default=now)

class Presign(BaseModel):
    file_name:str=Field(min_length=1,max_length=255); content_type:str; size:int=Field(gt=0)
class Complete(BaseModel):
    upload_id:str

def add_event(db,kind,aggregate,aid,payload,recorded=None):
    db.add(Event(idempotency_key=str(uuid.uuid4()),kind=kind,aggregate=aggregate,aggregate_id=str(aid),payload=json.dumps(payload,sort_keys=True,default=str),recorded=recorded or now()))

def demo_dates():
    current=now()
    month=current if current.day>=15 else current.replace(day=1)-timedelta(days=1)
    return {day:datetime(month.year,month.month,day,10,0) for day in (10,12,13,14)}

def company_key(text):
    words=re.findall(r"[a-z0-9]+",text.casefold())
    suffixes=[("private","limited"),("pvt","ltd"),("public","limited"),("limited",),("ltd",),("incorporated",),("inc",),("corporation",),("corp",),("llc",),("llp",)]
    changed=True
    while words and changed:
        changed=False
        for suffix in suffixes:
            if len(words)>=len(suffix) and tuple(words[-len(suffix):])==suffix:
                words=words[:-len(suffix)]; changed=True; break
    return " ".join(words)

def career_projection(rows):
    today=date.today(); current={}
    for row in sorted(rows,key=lambda x:(x.person_id,x.start_date,x.id)):
        if row.start_date>today or (row.end_date is not None and row.end_date<today): continue
        previous=current.get(row.person_id)
        if previous is None or (row.start_date,row.id)>(previous.start_date,previous.id): current[row.person_id]=row
    return current

def application_cycle(db):
    current=now()
    return (db.query(Cycle).filter(Cycle.opens<=current,Cycle.closes>=current).order_by(Cycle.year.desc()).first()
            or db.query(Cycle).order_by(Cycle.year.desc()).first())

def replay_batch(db,cursor:int,mode:str,bookmark_id:int,start_date=None,limit:int=500):
    query=db.query(Event.id)
    if mode=="since": query=query.filter(Event.recorded>=start_date)
    if mode=="bookmark":
        query=query.outerjoin(Receipt,and_(Receipt.event_id==Event.id,Receipt.consumer==CONSUMER)).filter(or_(Event.id>bookmark_id,Receipt.event_id.is_(None)))
    return [row[0] for row in query.filter(Event.id>cursor).order_by(Event.id).limit(limit).all()]

def valid_file_signature(content_type:str,signature:bytes):
    signatures={"application/pdf":b"%PDF-","image/jpeg":b"\xff\xd8\xff","image/png":b"\x89PNG\r\n\x1a\n"}
    expected=signatures.get(content_type)
    return expected is not None and signature.startswith(expected)

def init_db():
    last=None
    for _ in range(30):
        db=None
        try:
            Base.metadata.create_all(engine); db=Session()
            if db.query(Cycle).count()==0:
                t=now(); db.add(Cycle(year=2027,label="2026-27",opens=t-timedelta(days=30),closes=t+timedelta(days=60))); db.flush()
            if not db.query(Event).filter_by(kind="demo.story_seeded").first():
                cycle=application_cycle(db); dates=demo_dates()
                applicants=[
                    ("applicant01@example.test","Arun Kumar","WITHDRAWN","Interested in computer science and community problem-solving.",10),
                    ("applicant02@example.test","Kavya Raman","SUBMITTED","I want to build strong foundations in engineering and teamwork.",12),
                    ("applicant03@example.test","Nila Selvam","SHORTLISTED","I hope to combine college learning with practical projects.",12),
                    ("applicant04@example.test","Hari Prasad","DRAFT","Updated draft: I am interested in technology, communication, and helping my community.",12),
                ]
                records={}
                for email,name,status,answer,created_day in applicants:
                    person=db.query(Person).filter_by(email=email).first()
                    if not person: person=Person(name=name,email=email); db.add(person); db.flush()
                    old_name=person.name
                    person.name=name
                    if old_name!=name: add_event(db,"person.profile_updated","person",person.id,{"changed_fields":["name"],"before":{"name":old_name},"after":{"name":name},"synthetic":True},recorded=dates[14].replace(hour=14))
                    record=db.query(Application).filter_by(person_id=person.id,cycle_id=cycle.id).first()
                    if not record:
                        record=Application(person_id=person.id,cycle_id=cycle.id,status=status,answer=answer,submitted=None); db.add(record); db.flush(); old_status=status
                    else:
                        old_status=record.status; record.status=status; record.answer=answer
                    record.submitted=None if status=="DRAFT" else dates[10 if email.startswith("applicant01") else created_day]
                    records[email]=(person,record,old_status,status,created_day)
                for email,(person,record,old_status,status,created_day) in records.items():
                    if old_status!=status:
                        add_event(db,"application.status_changed","application",record.id,{"email":email,"from":old_status,"to":status,"reason":"Synthetic showcase refreshed; earlier audit entries retained."},recorded=dates[14].replace(hour=15))
                first_story_id=(db.query(Event.id).order_by(Event.id.desc()).first() or (0,))[0]+1
                arun,arun_app,*_=records["applicant01@example.test"]
                kavya,kavya_app,*_=records["applicant02@example.test"]
                nila,nila_app,*_=records["applicant03@example.test"]
                hari,hari_app,*_=records["applicant04@example.test"]
                for person,record,day in [(arun,arun_app,10),(kavya,kavya_app,12),(nila,nila_app,12),(hari,hari_app,12)]:
                    add_event(db,"application.created","application",record.id,{"person_id":person.id,"cycle":cycle.label,"synthetic":True,"name":person.name},recorded=dates[day])
                add_event(db,"application.status_changed","application",arun_app.id,{"email":arun.email,"from":"DRAFT","to":"SUBMITTED","reason":"Application submitted"},recorded=dates[10].replace(hour=11))
                add_event(db,"application.status_changed","application",arun_app.id,{"email":arun.email,"from":"SUBMITTED","to":"WITHDRAWN","reason":"Applicant withdrew; archived so the audit trail remains"},recorded=dates[12])
                add_event(db,"application.status_changed","application",kavya_app.id,{"email":kavya.email,"from":"DRAFT","to":"SUBMITTED","reason":"Application submitted"},recorded=dates[12].replace(hour=11))
                add_event(db,"application.status_changed","application",nila_app.id,{"email":nila.email,"from":"DRAFT","to":"SUBMITTED","reason":"Application submitted"},recorded=dates[12].replace(hour=12))
                add_event(db,"application.status_changed","application",nila_app.id,{"email":nila.email,"from":"SUBMITTED","to":"SHORTLISTED","reason":"Synthetic review completed"},recorded=dates[14])
                add_event(db,"application.draft_saved","application",hari_app.id,{"person_id":hari.id,"cycle":cycle.label},recorded=dates[12].replace(hour=13))
                add_event(db,"application.draft_updated","application",hari_app.id,{"person_id":hari.id,"cycle":cycle.label,"changed_fields":["answer"],"before":{"answer":"I am interested in learning technology."},"after":{"answer":hari_app.answer},"synthetic":True},recorded=dates[13])
                alumni=[("alumni01@example.test","Ananya Raman","Acme Technologies Pvt Ltd","Programme Associate","placement",date(2025,1,1)),("alumni02@example.test","Pranav Suresh","Acme Technologies Private Limited","Data Fellow","referral",date(2025,2,1))]
                for email,name,company,role,source,start in alumni:
                    person=db.query(Person).filter_by(email=email).first()
                    if not person: person=Person(name=name,email=email); db.add(person); db.flush()
                    person.name=name
                    if not db.query(Student).filter_by(person_id=person.id).first(): db.add(Student(person_id=person.id,cycle_id=cycle.id)); db.flush()
                    if not db.query(Career).filter_by(person_id=person.id).first():
                        career=Career(person_id=person.id,company=company,company_key=company_key(company),role=role,source=source,start_date=start); db.add(career); db.flush()
                        add_event(db,"career.entry_added","career",career.id,{"person_id":person.id,"company":company,"source":source},recorded=datetime.combine(start,datetime.min.time()))
                add_event(db,"demo.story_seeded","demo","journey-v1",{"cycle":cycle.label,"synthetic":True,"first_event_id":first_story_id},recorded=dates[14].replace(hour=16))
                db.commit()
            return
        except OperationalError as exc:
            last=exc
            if db: db.rollback()
            time.sleep(2)
        finally:
            if db: db.close()
    raise RuntimeError(f"MariaDB did not become ready: {last}")

def s3(endpoint=None):
    return boto3.client("s3",endpoint_url=endpoint or S3_INTERNAL,aws_access_key_id=ACCESS,aws_secret_access_key=SECRET,region_name="us-east-1",config=Config(signature_version="s3v4"))

def init_storage():
    client=s3()
    for _ in range(30):
        try:
            client.head_bucket(Bucket=BUCKET)
            return
        except Exception as exc:
            log.info("Waiting for S3-compatible storage: %s",exc)
            time.sleep(2)
    log.warning("Storage did not initialize; upload endpoints will retry.")
def deliver(eid):
    db=Session()
    try:
        item=db.query(Event).filter_by(id=eid).first()
        if not item or db.query(Receipt).filter_by(consumer=CONSUMER,event_id=eid).first(): return False
        db.add(Receipt(consumer=CONSUMER,event_id=eid))
        if item.kind=="application.status_changed":
            data=json.loads(item.payload)
            db.add(Outbox(event_id=item.id,recipient=data.get("email","synthetic-preview@example.test"),preview=f"Application status: {data.get('to','updated')}"))
        mark=db.query(Bookmark).filter_by(consumer=CONSUMER).first()
        if not mark: db.add(Bookmark(consumer=CONSUMER,event_id=item.id))
        else: mark.event_id=max(mark.event_id,item.id); mark.updated=now()
        db.commit(); return True
    except IntegrityError: db.rollback(); return False
    except Exception: db.rollback(); log.exception("Event processing failed"); return False
    finally: db.close()

async def event_worker():
    while True:
        db=Session()
        try:
            rows=(db.query(Event.id).outerjoin(Receipt,and_(Receipt.event_id==Event.id,Receipt.consumer==CONSUMER)).filter(Receipt.event_id.is_(None)).order_by(Event.id).limit(100).all())
            ids=[r[0] for r in rows]
        finally: db.close()
        for eid in ids: await asyncio.to_thread(deliver,eid)
        await asyncio.sleep(4)

@app.on_event("startup")
async def startup():
    init_db(); init_storage(); asyncio.create_task(event_worker())

CSS="""*{box-sizing:border-box}body{margin:0;background:#f7f5ef;color:#25221d;font:15px/1.65 'Aptos', 'Segoe UI', system-ui, sans-serif}header{background:#171615;color:#fff;padding:16px clamp(18px,3vw,52px);display:flex;gap:30px;align-items:center;flex-wrap:wrap;border-bottom:3px solid #e5b72f}header a{color:#eee8d8;text-decoration:none;font-size:12px}.brand{font-weight:900;color:#f1c644;letter-spacing:.1em;font-size:14px}nav{display:flex;gap:20px;flex:1;flex-wrap:wrap}main{width:100%;max-width:1720px;margin:auto;padding:35px clamp(18px,3vw,52px) 60px}h1{font-family:Georgia,'Times New Roman',serif;font-size:clamp(38px,5vw,64px);line-height:1.04;letter-spacing:-.05em;margin:10px 0}h1 span{color:#a97808}h2{font-family:Georgia,'Times New Roman',serif;font-size:23px;margin:4px 0 14px}.eyebrow{font-size:10px;font-weight:800;letter-spacing:.15em;color:#8b650d}.hero,.grid{display:grid;grid-template-columns:1fr 1fr;gap:16px;align-items:center}.journey,.card,.stat{background:#fff;border:1px solid #e7e0cf;border-radius:14px;padding:20px;margin:13px 0;box-shadow:0 5px 18px #17161508}.journey{background:#24211c;color:#fff;border-color:#3d382e}.steps,.stats{display:grid;grid-template-columns:repeat(4,1fr);gap:10px}.steps div{border-top:2px solid #e5b72f;padding:12px 4px;font-size:12px}.steps small{display:block;color:#c5bdac}.stats{grid-template-columns:repeat(6,minmax(0,1fr))}.stat b{display:block;font-size:29px}.stat small,p{color:#777166}.button,button{border:0;border-radius:8px;padding:11px 15px;background:#b78712;color:#171615;font-weight:800;font-size:12px;cursor:pointer;text-decoration:none;display:inline-block}.alt{background:#f3ecd9;color:#3a3018}.button:hover,button:hover{filter:brightness(.95)}input,textarea,select{font:13px system-ui;border:1px solid #d9d1bf;border-radius:7px;padding:10px;width:100%;margin:5px 0 12px;background:#fff}label{font-size:11px;font-weight:700;display:block}.row{display:grid;grid-template-columns:1fr 1fr;gap:12px}table{border-collapse:collapse;width:100%;min-width:700px}th,td{text-align:left;padding:11px;border-bottom:1px solid #eee9de;font-size:11px}th{background:#faf8f2;color:#6e5827}.scroll{overflow:auto}.badge{display:inline-block;padding:4px 8px;border-radius:99px;background:#f4edda;color:#5c4819;font-size:9px;font-weight:800}.notice{background:#f6f0de;border-left:3px solid #d5a524;padding:12px;border-radius:5px;font-size:12px;margin:12px 0}.timeline{padding:10px 0;border-bottom:1px solid #e7e0cf;font-size:11px}small{color:#777166}input[type=checkbox]{width:auto;margin:0 8px 0 0}footer{border-top:1px solid #e7e0cf;padding:18px clamp(18px,3vw,52px);color:#777166;font-size:10px;display:flex;justify-content:space-between}.section-title{display:flex;justify-content:space-between;align-items:end;gap:16px;margin:42px 0 12px}.section-title p{margin:0}.activity-list{display:grid;gap:0}.activity-item{display:grid;grid-template-columns:110px 18px 1fr;gap:14px;padding:14px 0;border-bottom:1px solid #e7e0cf}.activity-date{font-size:11px;color:#897c62}.activity-dot{width:10px;height:10px;border-radius:50%;background:#e0b32e;margin-top:5px;box-shadow:0 0 0 4px #f6f0de}.activity-copy{font-size:13px}.activity-copy small{display:block;margin-top:3px}.story-steps{display:grid;grid-template-columns:repeat(4,1fr);gap:14px}.story-step{background:#fff;border:1px solid #e7e0cf;border-radius:13px;padding:18px;min-height:150px}.story-step b{display:block;color:#9b710b;font-size:12px;letter-spacing:.1em;margin-bottom:9px}.story-step p{font-size:13px;margin:0}.progress-row{display:grid;grid-template-columns:110px 1fr 36px;gap:12px;align-items:center;margin:14px 0;font-size:12px}.track{height:8px;background:#eee8da;border-radius:99px;overflow:hidden}.fill{height:100%;background:#d9aa24;border-radius:99px}.quick-links{display:flex;gap:10px;flex-wrap:wrap;margin-top:22px}.card h2{margin-top:0}.journey,.card,.stat,.story-step{transition:transform .18s ease,box-shadow .18s ease}.card:hover,.story-step:hover{transform:translateY(-2px);box-shadow:0 10px 24px #17161510}@media(max-width:1000px){.stats{grid-template-columns:repeat(3,minmax(0,1fr))}}@media(max-width:800px){.hero,.grid{grid-template-columns:1fr}.steps,.story-steps{grid-template-columns:repeat(2,minmax(0,1fr))}.row{grid-template-columns:1fr}.stats{grid-template-columns:repeat(2,minmax(0,1fr))}.section-title{align-items:start;flex-direction:column}main{padding:24px 15px}.activity-item{grid-template-columns:76px 12px 1fr;gap:9px}footer{flex-wrap:wrap;gap:8px}}"""

def page(title,body):
    return HTMLResponse("<!doctype html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'><title>"+esc(title)+" · Maatram 360</title><style>"+CSS+"</style></head><body><header><a class='brand' href='/'>MAATRAM 360 · STUDENT JOURNEY</a><nav><a href='/'>Impact Home</a><a href='/apply'>First Step</a><a href='/admissions'>Selection Studio</a><a href='/alumni'>Career Bridge</a><a href='/events'>Change Ledger</a></nav><span class='badge'>SYNTHETIC DEMO</span></header><main>"+body+"</main><footer><span>One student · every chapter connected</span><span>Local prototype · synthetic data only</span></footer></body></html>")

@app.get("/",response_class=HTMLResponse)
def home():
    db=Session()
    try:
        cycle=application_cycle(db)
        if not cycle: return page("Impact Home","<h1>Start a cycle to see the student journey.</h1>")
        counts={status:db.query(Application).filter_by(cycle_id=cycle.id,status=status).count() for status in ["DRAFT","SUBMITTED","SHORTLISTED","SELECTED","REJECTED","WITHDRAWN"]}
        total=db.query(Application).filter_by(cycle_id=cycle.id).count()
        marker=db.query(Event).filter_by(kind="demo.story_seeded").first()
        start_id=json.loads(marker.payload).get("first_event_id",0) if marker else 0
        recent=db.query(Event).filter(Event.id>=start_id,Event.kind!="demo.story_seeded").order_by(Event.recorded.desc(),Event.id.desc()).limit(12).all() if start_id else []
        body=f"<section class='hero'><div><div class='eyebrow'>MAATRAM 360 · {esc(cycle.label)}</div><h1>One journey.<br><span>Every chapter connected.</span></h1><p>From first application through learning, mentor support, career, and giving back, keep the story together.</p><div class='quick-links'><a class='button' href='/admissions'>Open Selection Studio →</a><a class='button alt' href='/apply'>Explore First Step</a></div></div><div class='journey'><div class='eyebrow' style='color:#f1c644'>A PATHWAY THAT CONTINUES</div><div class='steps'><div>01<br>Begin<small>Draft + apply</small></div><div>02<br>Grow<small>Skills + mentors</small></div><div>03<br>Launch<small>Career history</small></div><div>04<br>Give back<small>Guide the next batch</small></div></div><small>ONE PERSON · ONE TRUSTED RECORD</small></div></section>"
        body+="<section class='stats'>"
        metrics=[("Applications",total,"in this cycle"),("Awaiting review",counts["SUBMITTED"],"submitted"),("Shortlisted",counts["SHORTLISTED"],"ready for selection"),("Selected",counts["SELECTED"],"linked students"),("Withdrawn",counts["WITHDRAWN"],"archived with history"),("Alumni",db.query(Student).count(),"career pathways")]
        for label,value,caption in metrics: body+=f"<div class='stat'>{label}<b>{value}</b><small>{esc(caption)}</small></div>"
        body+="</section><div class='section-title'><div><div class='eyebrow'>THE STORY SO FAR</div><h2>Small actions. A visible history.</h2></div><p>Synthetic demo activity · 10th–14th</p></div><section class='card'><div class='activity-list'>"
        for item in recent:
            payload=json.loads(item.payload); person_name=payload.get("name","")
            if not person_name and payload.get("email"):
                person=db.query(Person).filter_by(email=payload["email"]).first(); person_name=person.name if person else "Applicant"
            if not person_name and payload.get("person_id"):
                person=db.query(Person).filter_by(id=payload["person_id"]).first(); person_name=person.name if person else "Student"
            action={"application.created":"Application added","application.status_changed":"Status updated","application.draft_saved":"Draft saved","application.draft_updated":"Application edited","career.entry_added":"Career update added"}.get(item.kind,item.kind.replace("."," ").title())
            detail=payload.get("to") or payload.get("reason") or ("Draft details updated" if item.kind=="application.draft_updated" else "Recorded in the change ledger")
            body+=f"<div class='activity-item'><div class='activity-date'>{item.recorded.strftime('%d %b')}<br>{item.recorded.strftime('%H:%M')}</div><div class='activity-dot'></div><div class='activity-copy'><b>{esc(person_name or 'Maatram team')}</b> · {esc(action)}<small>{esc(detail)}</small></div></div>"
        if not recent: body+="<p>No recent activity yet. Start with a synthetic application.</p>"
        body+="</div></section>"
        body+="<div class='section-title'><div><div class='eyebrow'>ONE CONNECTED SYSTEM</div><h2>Designed around the real journey</h2></div><p>Move through the sections below, not separate spreadsheets.</p></div><section class='story-steps'><article class='story-step'><b>01 · FIRST STEP</b><h2>Save, return, submit</h2><p>Applicants can resume a draft, attach a verified document, and submit inside the cycle window.</p></article><article class='story-step'><b>02 · SELECTION STUDIO</b><h2>Decisions with reasons</h2><p>Filter each cycle, review in bulk, and keep every shortlist, selection, rejection, or withdrawal in the audit.</p></article><article class='story-step'><b>03 · CAREER BRIDGE</b><h2>Keep the path growing</h2><p>Track self-reported, referral, and placement history; normalize company spellings with predictable rules.</p></article><article class='story-step'><b>04 · CHANGE LEDGER</b><h2>Replay without repeats</h2><p>Append-only events, per-event receipts, and bookmarks make recovery safe after delays or restarts.</p></article></section>"
        body+="<section class='grid'><article class='card'><div class='eyebrow'>CYCLE PULSE</div><h2>Where applications stand</h2>"
        bars=[("Drafts",counts["DRAFT"]),("Submitted",counts["SUBMITTED"]),("Shortlisted",counts["SHORTLISTED"]),("Selected",counts["SELECTED"]),("Withdrawn",counts["WITHDRAWN"])]
        for label,value in bars:
            width=round(value*100/max(total,1)); body+=f"<div class='progress-row'><span>{label}</span><div class='track'><div class='fill' style='width:{width}%'></div></div><b>{value}</b></div>"
        body+="</article><article class='card'><div class='eyebrow'>WHY IT MATTERS</div><h2>Built for the volume</h2><p>The challenge statement describes about 12,000 applications and 500–700 selections each year. A shared record helps the team review fairly and keep each student's story intact.</p><div class='quick-links'><a class='button alt' href='/events'>Follow the Change Ledger →</a><a class='button alt' href='/alumni'>See Career Bridge →</a></div></article></section>"
        body+=f"<div class='notice'>Cycle {esc(cycle.label)} · opens {cycle.opens.strftime('%d %b %Y')} · closes {cycle.closes.strftime('%d %b %Y')}. This prototype uses synthetic names and reserved example.test emails only.</div>"
        return page("Impact Home",body)
    finally: db.close()

@app.get("/apply",response_class=HTMLResponse)
def apply_page(saved:str="",email:str=""):
    email=email.strip().casefold(); name=""; answer=""; upload_id=""; cycle_label="No cycle configured"; can_edit=False
    db=Session()
    try:
        cycle=application_cycle(db)
        if cycle:
            cycle_label=cycle.label
            can_edit=cycle.opens<=now()<=cycle.closes
            if email:
                person=db.query(Person).filter_by(email=email).first()
                record=db.query(Application).filter_by(person_id=person.id,cycle_id=cycle.id).first() if person else None
                if record and record.status=="DRAFT":
                    name=person.name; answer=record.answer or ""; upload_id=record.document_upload_id or ""
                elif record:
                    saved="already"
        elif email:
            db.close()
            return page("Apply","<div class='eyebrow'>PUBLIC APPLICATION</div><h1>Applications <span>closed.</span></h1><div class='notice'>No application cycle is configured. Ask staff to create a cycle before applying.</div>")
    finally:
        db.close()
    notice={"draft":"Draft saved. Enter the same email below and choose Continue draft to resume.","submitted":"Application submitted; your status change was recorded.","already":"An application for this cycle already exists for that email."}.get(saved,"")
    max_mb=(MAX_BYTES+1048575)//1048576
    js="""<script>async function uploadDoc(){let f=document.getElementById('file').files[0],s=document.getElementById('msg');if(!f){s.textContent='Choose a file first';return}if(f.size>__MAX_BYTES__){s.textContent='File is larger than __MAX_MB__ MB';return}let ext=f.name.split('.').pop().toLowerCase(),types={pdf:'application/pdf',jpg:'image/jpeg',jpeg:'image/jpeg',png:'image/png'},type=f.type||types[ext]||'';try{let r=await fetch('/api/uploads/presign',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({file_name:f.name,content_type:type,size:f.size})}),d=await r.json();if(!r.ok)throw Error(d.detail||'Upload link could not be created');let x=new FormData();Object.entries(d.fields).forEach(([k,v])=>x.append(k,v));x.append('file',f);let u=await fetch(d.upload_url,{method:'POST',body:x});if(!u.ok)throw Error('Storage rejected upload');let c=await fetch('/api/uploads/complete',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({upload_id:d.upload_id})}),v=await c.json();if(!c.ok)throw Error(v.detail||'File verification failed');document.getElementById('uploadid').value=v.upload_id;s.textContent='File verified and ready to attach'}catch(e){s.textContent=e.message}}document.getElementById('file').addEventListener('change',()=>{document.getElementById('uploadid').value='';document.getElementById('msg').textContent='New file selected; upload it before saving.'})</script>""".replace("__MAX_BYTES__",str(MAX_BYTES)).replace("__MAX_MB__",str(max_mb))
    lookup="<section class='card'><h2>Continue a saved draft</h2><form method='post' action='/apply/resume'><label>Use the same email<input required type='email' name='email' value='"+esc(email)+"' placeholder='applicant@example.test'></label><button class='alt'>Continue draft</button></form></section>"
    is_submitted=saved=="already"
    form=""
    if can_edit and not is_submitted:
        form="<section class='card'><form method='post'><label>Full name<input required name='name' maxlength='160' value='"+esc(name)+"' placeholder='Arun Kumar'></label><label>Email<input required type='email' name='email' maxlength='240' value='"+esc(email)+"' placeholder='arun@example.test'></label><label>What would you like to learn or contribute?<textarea name='answer' rows='4' maxlength='2000' placeholder='Tell us what you hope to learn and contribute.'>"+esc(answer)+"</textarea></label><input type='hidden' name='upload_id' id='uploadid' value='"+esc(upload_id)+"'><label>Document · PDF/JPG/PNG · max "+str(max_mb)+" MB<input id='file' type='file' accept='.pdf,.jpg,.jpeg,.png'></label><button class='alt' type='button' onclick='uploadDoc()'>Upload securely</button> <span id='msg'>"+("Verified document will stay attached." if upload_id else "")+"</span><p><button name='action' value='draft'>Save draft</button> <button name='action' value='submit'>Send application →</button></p></form></section>"+js
    elif not is_submitted:
        form="<div class='notice'>Applications for cycle "+esc(cycle_label)+" are outside the open window. Staff can review existing records, but new drafts and submissions are closed.</div>"
    body="<div class='eyebrow'>FIRST STEP · "+esc(cycle_label)+"</div><h1>Your next chapter <span>starts here.</span></h1><p>Save a draft, return with the same email, and submit before the cycle closes.</p>"+(f"<div class='notice'>{esc(notice)}</div>" if notice else "")+lookup+form+"<div class='notice'>Prototype only: use synthetic information. Do not enter real student details or identity documents.</div>"
    return page("First Step",body)

@app.post("/apply/resume",response_class=HTMLResponse)
def apply_resume(email:str=Form(...)):
    clean=email.strip().casefold()
    if len(clean)>240 or not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+",clean): raise HTTPException(400,"Enter the email used for the saved draft")
    return apply_page(email=clean)

@app.post("/apply")
def apply_submit(name:str=Form(...),email:str=Form(...),answer:str=Form(""),action:str=Form("submit"),upload_id:str=Form("")):
    db=Session()
    try:
        cycle=application_cycle(db)
        if not cycle or not(cycle.opens<=now()<=cycle.closes): raise HTTPException(400,"This application cycle is closed")
        if action not in {"draft","submit"}: raise HTTPException(400,"Invalid application action")
        clean=email.strip().casefold()
        if len(name.strip())<2 or len(name.strip())>160 or not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+",clean) or len(clean)>240: raise HTTPException(400,"Enter a valid name and email")
        if len(answer.strip())>2000: raise HTTPException(400,"Keep the response under 2,000 characters")
        person=db.query(Person).filter_by(email=clean).first()
        if not person: person=Person(name=name.strip(),email=clean); db.add(person); db.flush(); old_name=name.strip()
        else: old_name=person.name; person.name=name.strip()
        record=db.query(Application).filter_by(person_id=person.id,cycle_id=cycle.id).first()
        if record and record.status!="DRAFT": return RedirectResponse("/apply?saved=already",303)
        is_new=record is None
        old_answer=(record.answer or "") if record else ""; old_upload=record.document_upload_id if record else None
        if not record: record=Application(person_id=person.id,cycle_id=cycle.id,status="DRAFT"); db.add(record); db.flush()
        record.answer=answer.strip()
        if upload_id:
            upload=db.query(Upload).filter_by(id=upload_id,status="VERIFIED").first()
            if not upload: raise HTTPException(400,"Upload must be verified first")
            record.document_upload_id=upload.id
        changed_fields=[]; before={}; after={}
        if old_name!=name.strip(): changed_fields.append("name"); before["name"]=old_name; after["name"]=name.strip()
        if old_answer!=record.answer: changed_fields.append("answer"); before["answer"]=old_answer; after["answer"]=record.answer
        if old_upload!=record.document_upload_id: changed_fields.append("document"); before["document_upload_id"]=old_upload; after["document_upload_id"]=record.document_upload_id
        if is_new: add_event(db,"application.created","application",record.id,{"person_id":person.id,"cycle":cycle.label,"synthetic":clean.endswith(".test")})
        if action=="submit":
            record.status="SUBMITTED"; record.submitted=now()
            add_event(db,"application.status_changed","application",record.id,{"email":clean,"from":"DRAFT","to":"SUBMITTED","cycle":cycle.label,"upload_id":record.document_upload_id})
        elif is_new: add_event(db,"application.draft_saved","application",record.id,{"person_id":person.id,"cycle":cycle.label,"upload_id":record.document_upload_id})
        elif changed_fields: add_event(db,"application.draft_updated","application",record.id,{"person_id":person.id,"cycle":cycle.label,"changed_fields":changed_fields,"before":before,"after":after})
        else: add_event(db,"application.draft_saved","application",record.id,{"person_id":person.id,"cycle":cycle.label,"upload_id":record.document_upload_id})
        db.commit()
        return RedirectResponse("/apply?saved="+("submitted" if action=="submit" else "draft"),303)
    except Exception: db.rollback(); raise
    finally: db.close()

@app.get("/applications/{application_id}/edit",response_class=HTMLResponse)
def application_edit_page(application_id:int):
    db=Session()
    try:
        record=db.query(Application).filter_by(id=application_id).first()
        if not record: raise HTTPException(404,"Application not found")
        person=db.query(Person).filter_by(id=record.person_id).first()
        cycle=db.query(Cycle).filter_by(id=record.cycle_id).first()
        body=f"<div class='eyebrow'>SELECTION STUDIO · RECORD CORRECTION</div><h1>Edit with <span>a reason.</span></h1><p>{esc(cycle.label)} · current status <span class='badge'>{esc(record.status)}</span></p><section class='card'><form method='post' action='/applications/{record.id}/edit'><label>Applicant name<input name='name' maxlength='160' value='{esc(person.name)}' required></label><label>Application response<textarea name='answer' maxlength='2000' rows='6'>{esc(record.answer)}</textarea></label><label>Why is this record being corrected?<textarea name='reason' maxlength='500' minlength='3' required rows='3' placeholder='Required for the audit trail'></textarea></label><button>Save correction</button> <a class='button alt' href='/admissions'>Return to Selection Studio</a></form></section><div class='notice'>Edits add a new audit event. Earlier values and decisions remain in the append-only history.</div>"
        return page("Record Correction",body)
    finally: db.close()

@app.post("/applications/{application_id}/edit")
def application_edit(application_id:int,name:str=Form(...),answer:str=Form(""),reason:str=Form(...)):
    name=name.strip(); answer=answer.strip(); reason=reason.strip()
    if not 2<=len(name)<=160: raise HTTPException(400,"Enter a name between 2 and 160 characters")
    if len(answer)>2000: raise HTTPException(400,"Keep the response under 2,000 characters")
    if not 3<=len(reason)<=500: raise HTTPException(400,"Add a correction reason between 3 and 500 characters")
    db=Session()
    try:
        record=db.query(Application).filter_by(id=application_id).first()
        if not record: raise HTTPException(404,"Application not found")
        person=db.query(Person).filter_by(id=record.person_id).first()
        changed=[]; before={}; after={}
        if person.name!=name: before["name"]=person.name; after["name"]=name; person.name=name; changed.append("name")
        if (record.answer or "")!=answer: before["answer"]=record.answer or ""; after["answer"]=answer; record.answer=answer; changed.append("answer")
        if changed:
            add_event(db,"application.details_updated","application",record.id,{"person_id":person.id,"email":person.email,"changed_fields":changed,"before":before,"after":after,"reason":reason})
        db.commit()
        target="/admissions?edit_saved=1" if changed else "/admissions?edit_noop=1"
        return RedirectResponse(target,303)
    except Exception: db.rollback(); raise
    finally: db.close()

@app.get("/admissions",response_class=HTMLResponse)
def admissions(cycle_year:int=0,status:str="",updated:int=-1,skipped:int=0,cycle_created:int=0,edit_saved:int=0,edit_noop:int=0):
    statuses=["DRAFT","SUBMITTED","SHORTLISTED","SELECTED","REJECTED","WITHDRAWN"]
    if status and status not in statuses: raise HTTPException(400,"Invalid application status filter")
    if cycle_year<0: raise HTTPException(400,"Invalid cycle year")
    db=Session()
    try:
        cycles=db.query(Cycle).order_by(Cycle.year.desc()).all()
        query=db.query(Application,Person,Cycle).join(Person,Person.id==Application.person_id).join(Cycle,Cycle.id==Application.cycle_id)
        if cycle_year: query=query.filter(Cycle.year==cycle_year)
        if status: query=query.filter(Application.status==status)
        rows=query.order_by(Application.id.desc()).all()
        counts={c.year:{s:db.query(Application).filter_by(cycle_id=c.id,status=s).count() for s in ["SUBMITTED","SHORTLISTED","SELECTED","REJECTED","WITHDRAWN"]} for c in cycles}
        body="<div class='eyebrow'>STUDENT OPPORTUNITY · SELECTION STUDIO</div><h1>Find the next <span>bright step.</span></h1><p>Compare cycles, review applications, and preserve the reason behind every decision.</p>"
        if updated>=0: body+=f"<div class='notice'>Updated {updated} record(s); skipped {skipped} because their status did not fit the selected action.</div>"
        if cycle_created: body+="<div class='notice'>New cycle created and added to the Change Ledger.</div>"
        if edit_saved: body+="<div class='notice'>Correction saved. The earlier version remains in the audit history.</div>"
        if edit_noop: body+="<div class='notice'>Nothing changed, so no correction event was needed.</div>"
        body+="<section class='card'><h2>Cycle outcomes</h2><div class='scroll'><table><thead><tr><th>Cycle</th><th>Submitted</th><th>Shortlisted</th><th>Selected</th><th>Rejected</th><th>Withdrawn</th></tr></thead><tbody>"
        for c in cycles:
            v=counts[c.year]; body+=f"<tr><td>{esc(c.label)}</td><td>{v['SUBMITTED']}</td><td>{v['SHORTLISTED']}</td><td>{v['SELECTED']}</td><td>{v['REJECTED']}</td><td>{v['WITHDRAWN']}</td></tr>"
        if not cycles: body+="<tr><td colspan='6'>No cycles yet. Create one below.</td></tr>"
        body+="</tbody></table></div></section><form method='get'><div class='row'><label>Cycle<select name='cycle_year'><option value='0'>All cycles</option>"
        for c in cycles: body+=f"<option value='{c.year}' {'selected' if cycle_year==c.year else ''}>{esc(c.label)}</option>"
        body+="</select></label><label>Status<select name='status'><option value=''>All statuses</option>"
        for value in statuses: body+=f"<option value='{value}' {'selected' if status==value else ''}>{value}</option>"
        body+="</select></label></div><button class='alt'>Filter records</button></form><form method='post' action='/review'><input type='hidden' name='cycle_year' value='"+str(cycle_year)+"'><input type='hidden' name='status' value='"+esc(status)+"'><section class='card'><div class='row'><label>Action<select name='action'><option value='shortlist'>Shortlist submitted</option><option value='select'>Select shortlisted</option><option value='reject'>Reject submitted / shortlisted</option><option value='withdraw'>Withdraw / archive selected</option></select></label><label>Decision reason<input name='reason' maxlength='500' required minlength='3' placeholder='Required for every decision'></label></div><button>Apply to checked</button><div class='scroll'><table><thead><tr><th>Select</th><th>Applicant</th><th>Cycle</th><th>Status</th><th>Last submitted</th><th>Document</th><th>Record</th></tr></thead><tbody>"
        for app_record,person,cycle in rows:
            doc=f"<a href='/uploads/{app_record.document_upload_id}'>Open</a>" if app_record.document_upload_id else "—"
            body+=f"<tr><td><input type='checkbox' name='ids' value='{app_record.id}'></td><td>{esc(person.name)}<br><small>{esc(person.email)}</small></td><td>{esc(cycle.label)}</td><td><span class='badge'>{esc(app_record.status)}</span></td><td>{app_record.submitted.strftime('%d %b %Y') if app_record.submitted else 'Draft'}</td><td>{doc}</td><td><a href='/applications/{app_record.id}/edit'>Edit</a></td></tr>"
        if not rows: body+="<tr><td colspan='7'>No records match this cycle and status.</td></tr>"
        body+="</tbody></table></div></section></form><section class='card'><h2>Open a new cycle</h2><p>Each year stays separate so outcomes can be compared without overwriting history.</p><form method='post' action='/cycles'><div class='row'><label>Cycle end year<input type='number' name='year' min='2000' max='2200' value='2028' required></label><label>Display label<input name='label' maxlength='40' placeholder='2027-28'></label></div><div class='row'><label>Opens<input type='date' name='opens' required></label><label>Closes<input type='date' name='closes' required></label></div><button>Create cycle</button></form></section><div class='notice'>Selection creates a linked student record. Withdraw/archive keeps a history event; it never erases a student's journey.</div>"
        return page("Selection Studio",body)
    finally: db.close()

@app.post("/review")
def review(action:str=Form(...),reason:str=Form(""),ids:list[int]=Form(default=[]),cycle_year:int=Form(0),status:str=Form("")):
    if action not in {"shortlist","select","reject","withdraw"}: raise HTTPException(400,"Invalid action")
    if len(reason.strip())<3 or len(reason.strip())>500: raise HTTPException(400,"Add a decision reason between 3 and 500 characters")
    if not ids: raise HTTPException(400,"Select at least one application")
    db=Session()
    try:
        updated=0
        for record in (db.query(Application).filter(Application.id.in_(ids)).all() if ids else []):
            valid=(action=="shortlist" and record.status=="SUBMITTED") or (action=="select" and record.status=="SHORTLISTED") or (action=="reject" and record.status in {"SUBMITTED","SHORTLISTED"}) or (action=="withdraw" and record.status in {"DRAFT","SUBMITTED","SHORTLISTED"})
            if not valid: continue
            old=record.status; new={"shortlist":"SHORTLISTED","select":"SELECTED","reject":"REJECTED","withdraw":"WITHDRAWN"}[action]; record.status=new
            person=db.query(Person).filter_by(id=record.person_id).first()
            add_event(db,"application.status_changed","application",record.id,{"email":person.email,"from":old,"to":new,"reason":reason.strip(),"cycle_id":record.cycle_id})
            if new=="SELECTED" and not db.query(Student).filter_by(person_id=person.id).first():
                student=Student(person_id=person.id,cycle_id=record.cycle_id); db.add(student); db.flush()
                add_event(db,"student.created","student",student.id,{"person_id":person.id,"cycle_id":record.cycle_id,"synthetic":person.email.endswith(".test")})
            updated+=1
        db.commit()
        skipped=len(set(ids))-updated
        params=f"cycle_year={cycle_year}&status={status}&updated={updated}&skipped={skipped}"
        return RedirectResponse("/admissions?"+params,303)
    except Exception: db.rollback(); raise
    finally: db.close()

@app.post("/cycles")
def cycle_create(year:int=Form(...),label:str=Form(""),opens:str=Form(...),closes:str=Form(...)):
    if year<2000 or year>2200: raise HTTPException(400,"Enter a valid cycle end year")
    try:
        open_date=date.fromisoformat(opens); close_date=date.fromisoformat(closes)
    except ValueError: raise HTTPException(400,"Enter valid cycle dates")
    opens_at=datetime.combine(open_date,datetime.min.time()); closes_at=datetime.combine(close_date,datetime.max.time())
    if closes_at<=opens_at: raise HTTPException(400,"Cycle closing date must be after its opening date")
    label=label.strip() or f"{year-1}–{str(year)[-2:]}"
    if len(label)>40: raise HTTPException(400,"Cycle label must be 40 characters or fewer")
    db=Session()
    try:
        if db.query(Cycle).filter_by(year=year).first(): raise HTTPException(409,"That cycle year already exists")
        cycle=Cycle(year=year,label=label,opens=opens_at,closes=closes_at); db.add(cycle); db.flush()
        add_event(db,"cycle.created","cycle",cycle.id,{"year":year,"label":label,"opens":opens_at,"closes":closes_at})
        db.commit(); return RedirectResponse("/admissions?cycle_created=1",303)
    except IntegrityError:
        db.rollback(); raise HTTPException(409,"That cycle year already exists")
    except Exception: db.rollback(); raise
    finally: db.close()

@app.get("/alumni",response_class=HTMLResponse)
def alumni(company:str=""):
    db=Session()
    try:
        students=db.query(Student,Person).join(Person,Person.id==Student.person_id).all()
        history=db.query(Career).order_by(Career.start_date,Career.id).all()
        profiles=career_projection(history); key=company_key(company) if company.strip() else ""; has_filter=bool(company.strip())
        body="<div class='eyebrow'>GRADUATE NETWORK · CAREER BRIDGE</div><h1>Where learning becomes <span>possibility.</span></h1><p>Follow the next step after college with dated career history and a clear source for every update.</p><form method='get'><label>Find by company<input name='company' value='"+esc(company)+"' placeholder='Acme Technologies'></label><button class='alt'>Search</button></form><section class='grid'><article class='card'><h2>Add career update</h2><form method='post' action='/career'><label>Alumnus<select name='person_id'>"
        for student,person in students: body+=f"<option value='{person.id}'>{esc(person.name)}</option>"
        body+="</select></label><label>Company<input name='company' required></label><label>Role<input name='role' required></label><div class='row'><label>Source<select name='source'><option>self-reported</option><option>referral</option><option>placement</option></select></label><label>Start date<input name='start_date' type='date' required></label></div><label>End date (blank if current)<input name='end_date' type='date'></label><button>Add to history</button></form><p>Case/punctuation normalize; known legal suffixes (Pvt Ltd, Private Limited, Inc, LLC) are stripped. Raw spelling stays in history.</p></article><article class='card'><h2>Current profiles</h2><p>Normalized key: <b>"+esc(key or "all companies")+"</b></p>"
        matches=0
        for pid,career in profiles.items():
            if has_filter and career.company_key!=key: continue
            matches+=1; person=db.query(Person).filter_by(id=pid).first()
            count=sum(1 for item in history if item.person_id==pid)
            body+=f"<div class='timeline'><b>{esc(person.name)}</b> · {esc(career.role)} at {esc(career.company)}<br><small>Current · {esc(career.source)} · {count} career record(s)</small></div>"
        if not matches: body+="<p>No current alumni match that company.</p>"
        return page("Career Bridge",body+"</article></section>")
    finally: db.close()

@app.post("/career")
def career_add(person_id:int=Form(...),company:str=Form(...),role:str=Form(...),source:str=Form(...),start_date:str=Form(...),end_date:str=Form("")):
    if source not in {"self-reported","referral","placement"}: raise HTTPException(400,"Invalid source")
    try: started=date.fromisoformat(start_date); ended=date.fromisoformat(end_date) if end_date else None
    except ValueError: raise HTTPException(400,"Invalid date")
    if ended and ended<started: raise HTTPException(400,"End date comes before start")
    company=company.strip(); role=role.strip(); key=company_key(company)
    if not company or not key or len(company)>200: raise HTTPException(400,"Enter a company name (up to 200 characters)")
    if not role or len(role)>160: raise HTTPException(400,"Enter a role (up to 160 characters)")
    db=Session()
    try:
        if not db.query(Student).filter_by(person_id=person_id).first(): raise HTTPException(404,"Student not found")
        career=Career(person_id=person_id,company=company,company_key=key,role=role,source=source,start_date=started,end_date=ended)
        db.add(career); db.flush()
        add_event(db,"career.entry_added","career",career.id,{"person_id":person_id,"company":career.company,"source":source})
        db.commit(); return RedirectResponse("/alumni",303)
    except Exception: db.rollback(); raise
    finally: db.close()

@app.get("/events",response_class=HTMLResponse)
def events_page(scanned:int=-1,processed:int=0):
    db=Session()
    try:
        rows=db.query(Event).order_by(Event.id.desc()).limit(100).all()
        seen={r.event_id for r in db.query(Receipt).filter_by(consumer=CONSUMER).all()}
        bookmark=db.query(Bookmark).filter_by(consumer=CONSUMER).first()
        outbox=db.query(Outbox).count()
        body=f"<div class='eyebrow'>CHANGE HISTORY · JOURNEY LEDGER</div><h1>Every step, <span>remembered.</span></h1><p>Replay the timeline after an outage; saved receipts stop repeat notifications, and the worker checks for late events.</p>"
        if scanned>=0: body+=f"<div class='notice'>Replay scanned {scanned} event(s): {processed} newly processed, {scanned-processed} already processed or skipped. Re-running is safe.</div>"
        body+=f"<section class='grid'><article class='card'><h2>Journey replay</h2><form method='post' action='/replay'><label>Mode<select name='mode'><option value='bookmark'>Continue from saved place</option><option value='all'>Replay the full journey</option><option value='since'>Replay from a date</option></select></label><label>Date<input type='date' name='since'></label><button>Run replay</button></form><p>Bookmark: #{bookmark.event_id if bookmark else 0} · notification previews: {outbox}</p></article><article class='card'><h2>Safe to run again</h2><p>Per-event receipts and unique notification-outbox event IDs make replay idempotent. No real email is sent.</p></article></section><section class='card'><h2>Latest changes</h2>"
        for item in rows:
            state="processed" if item.id in seen else "pending"
            body+=f"<div class='timeline'>#{item.id} · {esc(item.kind)} · {esc(item.aggregate)} {esc(item.aggregate_id)} · {item.recorded.strftime('%d %b %H:%M')} · <span class='badge'>{state}</span></div>"
        return page("Change Ledger",body+"</section>")
    finally: db.close()

@app.post("/replay")
def replay(mode:str=Form("bookmark"),since:str=Form("")):
    if mode not in {"bookmark","all","since"}: raise HTTPException(400,"Choose a valid replay mode")
    start_date=None
    if mode=="since":
        if not since: raise HTTPException(400,"Choose a date for replay")
        try: start_date=datetime.combine(date.fromisoformat(since),datetime.min.time())
        except ValueError: raise HTTPException(400,"Invalid replay date")
    db=Session()
    try:
        mark=db.query(Bookmark).filter_by(consumer=CONSUMER).first()
        bookmark_id=mark.event_id if mark else 0
    finally: db.close()
    cursor=0; scanned=0; processed=0
    while True:
        db=Session()
        try:
            ids=replay_batch(db,cursor,mode,bookmark_id,start_date)
        finally: db.close()
        if not ids: break
        for eid in ids:
            scanned+=1
            if deliver(eid): processed+=1
        cursor=ids[-1]
    return RedirectResponse(f"/events?scanned={scanned}&processed={processed}",303)

@app.post("/api/uploads/presign")
def presign(body:Presign):
    suffix=Path(body.file_name).suffix.casefold()
    allowed={"application/pdf":{".pdf"},"image/jpeg":{".jpg",".jpeg"},"image/png":{".png"}}
    if body.content_type not in allowed or suffix not in allowed[body.content_type]: raise HTTPException(415,"Allowed: PDF, JPG/JPEG, PNG")
    if body.size>MAX_BYTES: raise HTTPException(413,f"Maximum size is {MAX_BYTES//1048576} MB")
    uid=str(uuid.uuid4()); filename=re.sub(r"[^a-zA-Z0-9._-]+","-",Path(body.file_name).name)[:120]; key=f"applications/{uid}/{filename}"
    db=Session()
    try:
        db.add(Upload(id=uid,object_key=key,filename=filename,content_type=body.content_type,size=body.size))
        add_event(db,"document.upload_authorized","upload",uid,{"filename":filename,"content_type":body.content_type,"size":body.size})
        db.commit()
    finally: db.close()
    try:
        post=s3(S3_PUBLIC).generate_presigned_post(Bucket=BUCKET,Key=key,Fields={"Content-Type":body.content_type},Conditions=[{"Content-Type":body.content_type},["content-length-range",body.size,body.size]],ExpiresIn=300)
    except Exception as exc: raise HTTPException(503,"Storage is starting; retry shortly") from exc
    return {"upload_id":uid,"upload_url":post["url"],"fields":post["fields"],"expires_in_seconds":300}

@app.post("/api/uploads/complete")
def complete(body:Complete):
    db=Session()
    try:
        upload=db.query(Upload).filter_by(id=body.upload_id).first()
        if not upload: raise HTTPException(404,"Upload record not found")
        if upload.status=="VERIFIED": return {"upload_id":upload.id,"status":upload.status}
        if upload.status!="PENDING": raise HTTPException(400,"This upload is no longer valid; create a new upload link")
        try:
            client=s3(); obj=client.head_object(Bucket=BUCKET,Key=upload.object_key)
        except ClientError as exc:
            code=exc.response.get("Error",{}).get("Code","")
            if code in {"404","NoSuchKey","NotFound"}: raise HTTPException(400,"Stored file not found; upload it again") from exc
            log.exception("Object storage could not verify an uploaded file")
            raise HTTPException(503,"Object storage is unavailable; retry verification shortly") from exc
        except Exception as exc:
            log.exception("Object storage could not verify an uploaded file")
            raise HTTPException(503,"Object storage is unavailable; retry verification shortly") from exc
        if int(obj.get("ContentLength",-1))!=upload.size or int(obj.get("ContentLength",-1))>MAX_BYTES or obj.get("ContentType","")!=upload.content_type:
            upload.status="REJECTED"; add_event(db,"document.upload_rejected","upload",upload.id,{"reason":"size_or_declared_type_mismatch"}); db.commit()
            raise HTTPException(400,"Stored file failed size/type verification")
        try:
            content=client.get_object(Bucket=BUCKET,Key=upload.object_key,Range="bytes=0-7")["Body"]
            signature=content.read(8); content.close()
        except Exception as exc: raise HTTPException(503,"Could not verify the uploaded file; retry shortly") from exc
        if not valid_file_signature(upload.content_type,signature):
            upload.status="REJECTED"; add_event(db,"document.upload_rejected","upload",upload.id,{"reason":"file_signature_mismatch"}); db.commit()
            raise HTTPException(415,"The file contents do not match the selected PDF/JPG/PNG type")
        upload.status="VERIFIED"
        add_event(db,"document.upload_verified","upload",upload.id,{"content_type":upload.content_type,"size":upload.size})
        db.commit()
        return {"upload_id":upload.id,"status":upload.status}
    finally: db.close()

@app.get("/uploads/{upload_id}")
def download(upload_id:str):
    db=Session()
    try:
        upload=db.query(Upload).filter_by(id=upload_id,status="VERIFIED").first()
        if not upload: raise HTTPException(404,"Verified document not found")
        url=s3(S3_PUBLIC).generate_presigned_url("get_object",Params={"Bucket":BUCKET,"Key":upload.object_key},ExpiresIn=300)
        return RedirectResponse(url,302)
    finally: db.close()

@app.get("/api/alumni")
def alumni_query(company:str=""):
    db=Session()
    try:
        rows=db.query(Career).order_by(Career.start_date,Career.id).all()
        profiles=career_projection(rows); key=company_key(company) if company.strip() else ""; has_filter=bool(company.strip()); result=[]
        for pid,career in profiles.items():
            if has_filter and career.company_key!=key: continue
            person=db.query(Person).filter_by(id=pid).first()
            result.append({"person_id":pid,"name":person.name,"company":career.company,"company_key":career.company_key,"role":career.role,"source":career.source})
        return {"normalized_company":key,"alumni":result}
    finally: db.close()

@app.get("/health")
def health():
    db=Session()
    try:
        db.execute(text("SELECT 1"))
        return {"ok":True,"service":"maatram","database":"ready"}
    except Exception as exc:
        log.exception("Health check could not reach the database")
        raise HTTPException(503,"Database is unavailable") from exc
    finally: db.close()
