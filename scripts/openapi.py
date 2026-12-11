#!/usr/bin/env python3
"""Build OpenAPI 3.1 (JSON is a YAML 1.2 subset)."""
import json
from pathlib import Path

root = Path(__file__).resolve().parents[1]
spec = {
    "openapi":"3.1.0",
    "info":{"title":"РУХ · Fitness Club C06","version":"2.0.0","description":"Один API-контракт для курсів Web і DPC."},
    "servers":[{"url":"http://localhost:8080"}],
    "tags":[{"name":"Web"},{"name":"DPC"},{"name":"Platform"}],
    "paths":{},
    "components":{
        "securitySchemes":{"SessionToken":{"type":"http","scheme":"bearer","description":"Токен з /v1/auth/login"},
                            "ServiceToken":{"type":"http","scheme":"bearer","description":"Параметр SERVICE_TOKEN"}},
        "schemas":{"ProblemDetails":{"type":"object","required":["type","title","status","detail","request_id"],"properties":{
            "type":{"type":"string","format":"uri-reference"},"title":{"type":"string"},"status":{"type":"integer"},
            "detail":{"type":"string"},"request_id":{"type":"string"},
        }}},
    },
}
string={"type":"string"}
integer={"type":"integer"}
boolean={"type":"boolean"}
object_schema={"type":"object","additionalProperties":True}
date={"type":"string","format":"date-time"}
pos={"type":"string","pattern":"^[0-9]+$"}
fixture="0d86d722-e1f7-46eb-a78e-d13351702de0"
entry="check-entry-001"
stamp="2026-01-01T10:01:00.000Z"


def parameter(name, where="header", required=False, value=None, schema=string):
    definition={"name":name,"in":where,"required":required,"schema":schema}
    if value is not None:
        definition["example"]=value
    return definition


def content(example, schema=None):
    return {"schema":schema or object_schema,"examples":{"demo":{"value":example}}}


def endpoint(method,path,id,title,course,example=None,status=200,auth=None,request=None,params=(),headers=None,errors=()):
    descriptor={"operationId":id,"summary":title,"tags":[course],"security":[{auth:[]}] if auth else [],
                "x-course":{"course":course,"role":id},"responses":{}}
    definition={"description":{200:"Успішно",201:"Створено",202:"Прийнято",204:"Виконано",303:"Переспрямування",101:"Протокол оновлено"}[status]}
    if example is not None:
        definition["content"]={"application/json":content(example)}
    definition["headers"]={"X-Request-ID":{"schema":string,"description":"Ідентифікатор запиту"}}
    for name,value in (headers or {}).items():
        definition["headers"][name]={"schema":string,"example":value,"description":name}
    descriptor["responses"][str(status)]=definition
    for code in sorted(set(errors)|({401} if auth else set())):
        detail={400:"Некоректний запит",401:"Потрібна автентифікація",403:"Доступ заборонено",404:"Ресурс не знайдено",
                409:"Конфлікт станів",410:"Курсор застарів",412:"Застаріла версія",422:"Помилка валідації",428:"Потрібен заголовок If-Match",
                429:"Черга заповнена",503:"Сервіс тимчасово недоступний"}[code]
        descriptor["responses"][str(code)]={"description":detail,"content":{"application/problem+json":{
            "schema":{"$ref":"#/components/schemas/ProblemDetails"},
            "examples":{"demo":{"value":{"type":"about:blank","title":detail,"status":code,"detail":detail,"request_id":fixture}}},
        }}}
        if code in (429,503):
            descriptor["responses"][str(code)]["headers"]={"Retry-After":{"schema":string,"description":"Секунд до наступної спроби"}}
    if request is not None:
        example,properties,required=request
        descriptor["requestBody"]={"required":bool(required),"content":{"application/json":content(example,{
            "type":"object","properties":properties,"required":required,"additionalProperties":False,
        })}}
    all_params=list(params)
    if "{id}" in path:
        all_params.append(parameter("id","path",True,entry if "/entries" in path else fixture))
    if all_params:
        descriptor["parameters"]=all_params
    spec["paths"].setdefault(path,{})[method]=descriptor


S="SessionToken"
T="ServiceToken"
W="Web"
D="DPC"
K=parameter("Idempotency-Key",required=True,value="demo-001")
enrollment={"id":fixture,"member_id":"ana","class_id":"strength","status":"enrolled","seats":1,"partner_id":None,
            "queue_pos":"1","offer_expires_at":None,"version":1,"created_at":stamp}
operation={"id":fixture,"member_id":"ana","enrollment_id":fixture,"status":"pending","version":1,"result":None}
window={"club_id":"lab","window_start":"2026-01-01T10:00:00.000Z","window_end":"2026-01-01T10:15:00.000Z","ins":"1","outs":"1"}

endpoint("get","/health","health","Перевірити живучість","Platform",{"status":"ok","instance":"app-a"})
endpoint("get","/ready","ready","Перевірити готовність","Platform",{"status":"ready","instance":"app-a"},errors=[503])
endpoint("get","/v1/classes","schedule","Отримати розклад",W,{"items":[{"id":"strength","club_id":"kyiv",
  "title":"Силове тренування","trainer_id":"coach","starts_at":stamp,"duration_min":50,"capacity":2,"available":2,"price_minor":25000,"currency":"UAH","cancelled":False}]})
endpoint("post","/v1/auth/login","login","Відкрити сесію",W,{"token":"example-token","expires_in":28800,"user":{"id":"ana","login":"anna","role":"user"}},
  request=({"login":"anna","password":"fitness-demo"},{"login":string,"password":string,"token_format":{"enum":["opaque","jwt"]}},["login","password"]),errors=[400,401,422,429])
endpoint("post","/v1/auth/logout","logout","Відкликати сесію",W,status=204,auth=S)
endpoint("get","/v1/me","me","Отримати користувача",W,{"id":"ana","login":"anna","role":"user"},auth=S)
endpoint("post","/v1/enrollments","createEnrollment","Записатися або стати в чергу",W,enrollment,201,S,
  ({"class_id":"strength"},{"class_id":string,"partner_id":string},["class_id"]),[K],{"Location":"/v1/enrollments/"+fixture,"ETag":'"1"'},[400,404,409,422])
endpoint("get","/v1/enrollments","listEnrollments","Прочитати власні записи",W,{"items":[enrollment],"next_cursor":None},auth=S,params=[
  parameter("limit","query",value=20,schema={"type":"integer","minimum":1,"maximum":50}),parameter("cursor","query")],errors=[400])
endpoint("get","/v1/enrollments/{id}","getEnrollment","Прочитати власний запис",W,enrollment,auth=S,headers={"ETag":'"1"'},errors=[404])
endpoint("post","/v1/enrollments/{id}/accept","acceptOffer","Прийняти пропозицію",W,enrollment|{"version":3},auth=S,
  request=({}, {}, []),params=[parameter("If-Match",required=True,value='"2"')],headers={"ETag":'"3"'},errors=[404,409,412,428])
endpoint("post","/v1/enrollments/{id}/cancel","cancelEnrollment","Скасувати запис",W,enrollment|{"status":"cancelled","version":2},
  auth=S,request=({}, {}, []),headers={"ETag":'"2"'},errors=[404])
endpoint("post","/v1/classes/{id}/close","closeClass","Скасувати тренування як тренер",W,{"id":"strength","cancelled":True},
  auth=S,request=({}, {}, []),errors=[403,404])
endpoint("post","/v1/enrollments/{id}/visits","chargeVisit","Запустити списання заняття",W,operation,202,S,({}, {}, []),[K],
  {"Location":"/v1/operations/"+fixture,"Retry-After":"1"},[400,404,409,422])
endpoint("get","/v1/operations/{id}","operation","Прочитати стан довгої операції",W,operation,auth=S,headers={"Retry-After":"1"},errors=[404])
endpoint("post","/v1/ws-tickets","issueTicket","Отримати одноразовий квиток на 30 секунд",W,{"ticket":"example-ticket","expires_in":30},
  201,S,({}, {}, []))
endpoint("get","/v1/ws","websocket","Відкрити підписку після перевірки квитка та Origin",W,status=101,params=[
  parameter("ticket","query",True,"example-ticket"),parameter("Origin",value="http://localhost:3000")],errors=[401,403,503])
endpoint("get","/v1/me/notifications","notifications","Дочитати сповіщення після позиції",W,
  {"items":[{"id":fixture,"type":"seat.offered","position":"1","offer_expires_at":stamp}]},auth=S,
  params=[parameter("after","query",value="0",schema=pos),parameter("through","query",value="1",schema=pos)],errors=[400,410])
endpoint("get","/v1/me/notifications/head","notificationHead","Прочитати верхню межу стрічки",W,{"head":"1"},auth=S)
endpoint("post","/v1/entries","submitEntry","Прийняти подію турнікета",D,{"entry_id":entry,"status":"queued"},202,T,
  ({"entry_id":entry,"member_id":"ana","club_id":"kyiv","event_time":stamp,"direction":"in"},
   {"entry_id":string,"member_id":string,"club_id":string,"event_time":{"oneOf":[date,integer]},
    "direction":{"type":"string","enum":["in","out"]}},["entry_id","member_id","club_id","event_time"]),
  [parameter("Idempotency-Key",value=entry)],{"Location":"/v1/entries/"+entry},[400,404,409,422,429,503])
endpoint("get","/v1/entries/{id}","entry","Прочитати стан і вимірювання запиту",D,
  {"entry_id":entry,"member_id":"ana","club_id":"kyiv","status":"done","event_time":stamp,"direction":"in",
   "result":{"status":"done","inside":1,"visits_left":19}},auth=T,errors=[404])
endpoint("get","/v1/club-load/{id}","load","Прочитати місткість і поточний стан залу",D,{"club_id":"kyiv","capacity":3,"inside":1},auth=T,errors=[404])
endpoint("get","/metrics","metrics","Прочитати метрики черги",D,{"queue":0,"active":0,"overflows":5,"p95":355,"unit":"ms","sample":30},auth=T)
endpoint("post","/v1/compute","computeIntegral","Паралельно оцінити число відвідувань",D,
  {"value":320,"reference":320,"error":0,"time_ms":85,"workers":2,"method":"midpoint","mode":"local"},auth=T,
  request=({"a":0,"b":16,"n":200000,"workers":2,"method":"midpoint","order":"forward"},
           {"a":{"type":"number"},"b":{"type":"number"},"A":{"type":"number"},"B":{"type":"number"},"n":integer,
            "workers":{"enum":[1,2,4]},"method":{"enum":["midpoint","trapezoid","simpson"]},
            "order":{"enum":["forward","reverse","pairwise","compensated"]},"mode":{"enum":["local","race","locked"]},
            "schedule":{"enum":["static","dynamic"]},"engine":{"enum":["process","ray"]},"async":boolean},[]),
  errors=[400,422,429])
spec["paths"]["/v1/compute"]["post"]["responses"]["202"]={
  "description":"Розрахунок запущено з async=true",
  "headers":{"Location":{"schema":string,"example":"/v1/compute/"+fixture}},
  "content":{"application/json":content({"id":fixture,"status":"running"})},
}
endpoint("get","/v1/compute/{id}","computeStatus","Прочитати стан розрахунку",D,{"id":fixture,"status":"running"},auth=T,errors=[404])
endpoint("delete","/v1/compute/{id}","cancelCompute","Скасувати розрахунок",D,{"id":fixture,"status":"cancelled"},auth=T,errors=[404])
endpoint("get","/v1/histogram","histogram","Показати тривалість відвідувань",D,{"items":[{"start":30,"count":"2"}]},auth=T,params=[parameter("workers","query",value=4,schema={"enum":[1,2,4]})],errors=[422])
endpoint("post","/v1/reports/main/refresh","refreshReport","Запустити Spark-звіт",D,{"id":fixture,"status":"pending"},202,T,
  ({"size":600,"salt":False},{"size":integer,"salt":boolean,"partitions":integer,"hot":integer,"join":{"enum":["broadcast","shuffle"]},"aqe":boolean},[]),headers={"Location":"/v1/reports/main"},errors=[422])
endpoint("get","/v1/reports/main","mainReport","Отримати останній звіт",D,{"id":fixture,"status":"done","result":{"items":[]}},auth=T)
endpoint("get","/v1/reports/main/reference","referenceReport","Отримати незалежний еталон",D,{"id":fixture,"status":"done","items":[]},auth=T)
endpoint("get","/v1/panel","streamPanel","Прочитати фіналізовані вікна",D,{"items":[window]},auth=T)
endpoint("get","/v1/panel/batch","batchPanel","Прочитати незалежний пакетний розрахунок вікон",D,{"items":[window]},auth=T)
endpoint("get","/v1/coordinator","coordinator","Прочитати власника ролі",D,
  {"role":"seat-distributor","owner":"coordinator-a","generation":"12"},auth=T)
endpoint("get","/v1/history","history","Прочитати історію призначень і fencing",D,
  {"items":[{"seq":"1","action":"register","owner":"coordinator-a","generation":"12","current_generation":"12","accepted":True}]},auth=T)

accept=spec["paths"]["/v1/enrollments/{id}/accept"]
accept["patch"]={**accept["post"],"operationId":"patchAcceptOffer"}
endpoint("get","/v1/auth/oidc/start","oidcStart","Почати вхід через Keycloak",W,status=303,
  headers={"Location":"http://localhost:8188/realms/fitness/protocol/openid-connect/auth"},errors=[404])
endpoint("get","/v1/auth/oidc/callback","oidcCallback","Прийняти код постачальника OpenID Connect",W,status=303,
  headers={"Location":"http://localhost:3000/#oidc=example"},errors=[400,401,403,404],
  params=[parameter("state","query",True),parameter("code","query",True)])
endpoint("post","/v1/auth/oidc/exchange","oidcExchange","Обміняти одноразовий код на сесію",W,
  {"token":"demo","user":{"id":"ana","role":"user","login":"anna"},"expires_in":28800},
  request=({"code":"example"},{"code":string},["code"]),errors=[401,404,422])
endpoint("get","/v1/quarantine","quarantineList","Прочитати карантин подій",W,{"items":[]},auth=S,errors=[403])
endpoint("post","/v1/quarantine/{id}/replay","replayEvent","Повторити подію з тим самим ідентифікатором",W,
  {"event_id":fixture,"state":"queued"},status=202,auth=S,errors=[403,404,422])
endpoint("get","/v1/me/presence","presence","Прочитати чинні оренди WebSocket",W,{"items":[]},auth=S)
endpoint("get","/v1/me/notifications/sse","notificationSse","Підписатися на серверні події",W,
  auth=S,params=[parameter("Last-Event-ID",value="1"),parameter("after","query",value="0")],errors=[400,410])
spec["paths"]["/v1/me/notifications/sse"]["get"]["responses"]["200"]["content"]={
  "text/event-stream":{"schema":string,"example":'id: 2\ndata: {"position":"2"}\n\n'}
}
endpoint("get","/v1/reports/main/published","publishedReport","Прочитати опубліковану версію звіту",D,
  {"id":fixture,"directory":"/data/reports/"+fixture,"result":{"items":[]}},auth=T,errors=[404])
endpoint("get","/v1/panel/short","shortPanel","Прочитати п’ятихвилинні вікна",D,{"items":[]},auth=T)
endpoint("get","/v1/panel/sessions","sessionsPanel","Прочитати завершені сеанси",D,{"items":[]},auth=T)

(root/"openapi.yaml").write_text(json.dumps(spec,ensure_ascii=False,indent=2)+"\n", encoding="utf-8")
