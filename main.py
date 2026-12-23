import asyncio, base64, json, os, sqlite3, hashlib, re
from contextlib import closing
import aiohttp
from astrbot.api.event import filter, AstrMessageEvent
from astrbot.api.star import Star, StarTools, Context

URL="https://api.github.com/repos/Caihangnnn/Tendou-Kei-Wiki/contents/data/kei-feedback.json"
PAT=r"^/?(?:凯伊|柯伊)(绑定|反馈|建议|待审|通过|拒绝|状态|同步|帮助|查询)(?:\s+([\s\S]+))?$"

class KeiFeedback(Star):
    def __init__(self, context: Context):
        super().__init__(context)
        self.path=StarTools.get_data_dir("astrbot_plugin_kei_feedback")/"kei.sqlite3"
        self.lock=asyncio.Lock()
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript("""
            CREATE TABLE IF NOT EXISTS config(k TEXT PRIMARY KEY,v TEXT);
            CREATE TABLE IF NOT EXISTS records(id INTEGER PRIMARY KEY,kind TEXT,raw TEXT,status TEXT,summary TEXT);
            """)

    @filter.regex(PAT)
    async def handle(self,event:AstrMessageEvent):
        if event.get_platform_id()!="哈基米官方版" or not event.get_group_id():
            return
        m=re.fullmatch(PAT,event.message_str.strip())
        if not m:
            return
        async with self.lock:
            with closing(sqlite3.connect(self.path)) as db, db:
                result=await self.run(db,str(event.get_group_id()),event.is_admin(),m[1],(m[2] or "").strip())
        if result:
            event.stop_event()
            yield event.plain_result(result)

    async def run(self,db,group,admin,op,arg):
        q=db.execute
        cfg=dict(q("SELECT k,v FROM config"))
        if not cfg.get("group"):
            if admin and op=="绑定":
                q("INSERT INTO config VALUES('group',?)",(group,))
                return "已绑定本群。发送 凯伊帮助 查看用法。"
            return "请 AstrBot 管理员在目标群发送 凯伊绑定。" if admin else None
        if group!=cfg["group"]:
            return
        if op=="帮助":
            return "凯伊反馈 描述 / 凯伊建议 想法 / 凯伊查询 编号。请勿提供隐私信息，审核后仅公开摘要。"
        if op in ("反馈","建议"):
            if not 4<=len(arg)<=500:
                return "请输入 4 到 500 字，建议注明版本和复现步骤。"
            old=q("SELECT id FROM records WHERE kind=? AND raw=? AND status!='拒绝'",(op,arg)).fetchone()
            if old:
                return f"已记录相同内容 #{old[0]}"
            i=q("INSERT INTO records(kind,raw,status) VALUES(?,?,'待审')",(op,arg)).lastrowid
            return f"小鲸已记录{op} #{i}，待管理员审核。"
        if op=="查询":
            row=q("SELECT status,summary FROM records WHERE id=?",(arg,)).fetchone()
            return f"{row[0]} {row[1] or ''}" if row else "编号不存在"
        if not admin:
            return "该操作仅限 AstrBot 管理员。"
        if op=="绑定":
            return "本群已绑定。"
        if op=="待审":
            return "\n".join(f"#{i} {k} {r[:120]}" for i,k,r in q("SELECT id,kind,raw FROM records WHERE status='待审' ORDER BY id LIMIT 4")) or "没有待审记录"
        if op=="同步":
            rows=[dict(zip(("id","kind","status","summary"),r)) for r in q("SELECT id,kind,status,summary FROM records WHERE summary IS NOT NULL ORDER BY id DESC")]
            if not rows:
                return "暂无公开摘要"
            try:
                return await self.sync(db,cfg,rows)
            except Exception:
                return "同步失败，记录已保留，请检查网络和仓库权限。"
        parts=arg.split(maxsplit=1)
        i=parts[0] if parts else ""
        value=parts[1].strip() if len(parts)>1 else ""
        if op=="拒绝":
            cur=q("UPDATE records SET status='拒绝' WHERE id=? AND status='待审'",(i,))
        elif op=="通过" and 1<=len(value)<=160 and not re.search(r'https?://|@|\d{7}',value):
            cur=q("UPDATE records SET summary=?,status='已收录' WHERE id=? AND status='待审'",(value,i))
        elif op=="状态" and value in ("修复中","已修复","已采纳","已计划","已收录"):
            cur=q("UPDATE records SET status=? WHERE id=? AND summary IS NOT NULL",(value,i))
        else:
            return "凯伊通过 编号 脱敏摘要（限160字） / 凯伊拒绝 编号 / 凯伊状态 编号 已修复"
        return "已保存，公开变更需发送 凯伊同步。" if cur.rowcount else "请检查编号或当前状态。"

    async def sync(self,db,cfg,rows):
        token=os.getenv("KEI_WIKI_TOKEN")
        if not token:
            return "尚未设置服务器环境变量 KEI_WIKI_TOKEN，审核记录已保留。"
        headers={"Authorization":"Bearer "+token}
        data=(json.dumps(rows,ensure_ascii=False,indent=2)+"\n").encode()
        async with aiohttp.ClientSession(headers=headers,timeout=aiohttp.ClientTimeout(total=18)) as s:
            async with s.get(URL,params={"ref":"main"},allow_redirects=False) as r:
                if r.status!=200:
                    return f"读取失败 HTTP {r.status}"
                old=await r.json()
            remote=base64.b64decode(old["content"])
            if remote==data:
                sha=old["sha"]
            else:
                if cfg.get("sha")!=old["sha"] and remote.strip()!=b"[]":
                    return "远端文件已被其他人修改，已停止覆盖。"
                body=dict(message="更新已审核的社区反馈",branch="main",sha=old["sha"],content=base64.b64encode(data).decode())
                async with s.put(URL,json=body,allow_redirects=False) as r:
                    if r.status!=200:
                        return f"提交失败 HTTP {r.status}"
                    sha=(await r.json())["content"]["sha"]
            db.execute("INSERT OR REPLACE INTO config VALUES('sha',?)",(sha,))
            return f"GitHub 已同步 {len(rows)} 条，网页部署可能稍有延迟。"
