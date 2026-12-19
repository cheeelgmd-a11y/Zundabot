import asyncio, os, sqlite3, random, time, logging
from aiogram import Bot, Dispatcher, F
from aiogram.types import Message
from openai import AsyncOpenAI

logging.basicConfig(level=logging.INFO)
db=sqlite3.connect(os.getenv('DB_PATH','zunda.db'))
db.row_factory=sqlite3.Row
db.executescript('''CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY, coins INTEGER DEFAULT 0, xp INTEGER DEFAULT 0, daily INTEGER DEFAULT 0, work INTEGER DEFAULT 0, rep INTEGER DEFAULT 0, partner INTEGER, item INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS media(id INTEGER PRIMARY KEY, kind TEXT, name TEXT, file TEXT);
CREATE TABLE IF NOT EXISTS settings(id INTEGER PRIMARY KEY, ai INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS history(id INTEGER PRIMARY KEY, messages TEXT);
CREATE TABLE IF NOT EXISTS proposals(id INTEGER PRIMARY KEY, target INTEGER);
''')
import json

def user(uid):
    db.execute('INSERT OR IGNORE INTO users(id) VALUES(?)',(uid,)); db.commit()
    return db.execute('SELECT * FROM users WHERE id=?',(uid,)).fetchone()
def update(uid, sql, args=()):
    db.execute('UPDATE users SET '+sql+' WHERE id=?',(*args,uid)); db.commit()
def ai_on(uid):
    r=db.execute('SELECT ai FROM settings WHERE id=?',(uid,)).fetchone(); return r and r[0]
def set_ai(uid, value):
    db.execute('INSERT OR REPLACE INTO settings VALUES(?,?)',(uid,value)); db.commit()
ADMIN=int(os.getenv('ADMIN_ID','0'))
client=AsyncOpenAI(api_key=os.getenv('OPENROUTER_API_KEY'),base_url='https://openrouter.ai/api/v1') if os.getenv('OPENROUTER_API_KEY') else None
last={}
HELP='''🌱 Команды Зундамон:
зунда помощь / профиль / баланс / работа / ежедневка / топ
зунда магазин / купить / инвентарь
зунда арт / песня / песня НАЗВАНИЕ / музыка
зунда ии / стоп
зунда репутация (ответом на сообщение)
зунда брак (ответом на сообщение) / согласен / развод
зунда дуэль (ответом на сообщение) / монетка
Админ: зунда добавить арт НАЗВАНИЕ или зунда добавить песню НАЗВАНИЕ (ответом на файл).'''
dp=Dispatcher()
@dp.message(F.text | F.caption)
async def handle(m:Message):
    if not m.from_user or m.from_user.is_bot: return
    uid=m.from_user.id; u=user(uid); s=(m.text or m.caption or '').strip(); low=s.lower(); now=int(time.time())
    if not (low=='зунда' or low.startswith('зунда ')):
        if ai_on(uid) and m.text and not low.startswith('/'):
            if not client: return
            if now-last.get(uid,0)<3: return
            last[uid]=now
            row=db.execute('SELECT messages FROM history WHERE id=?',(uid,)).fetchone(); hist=json.loads(row[0]) if row else []
            try:
                res=await client.chat.completions.create(model=os.getenv('AI_MODEL','openai/gpt-4o-mini'),messages=[{'role':'system','content':'Ты Зунда (Зундамон), милая зелёная вымышленная героиня. Представляйся Зундой, говори по-русски, иногда добавляй «дзун». Будь дружелюбной. Не выдавай себя за человека.'},*hist,{'role':'user','content':m.text}],max_tokens=400)
                ans=res.choices[0].message.content or 'Дзун, я задумалась!'; hist=(hist+[{'role':'user','content':m.text},{'role':'assistant','content':ans}])[-12:]; db.execute('INSERT OR REPLACE INTO history VALUES(?,?)',(uid,json.dumps(hist,ensure_ascii=False))); db.commit(); await m.answer(ans[:4000],parse_mode=None)
            except Exception: logging.exception('AI error'); await m.answer('Дзун, нейросеть сейчас недоступна.')
        elif m.text and not low.startswith('/') and now-last.get(('xp',uid),0)>=60:
            update(uid,'xp=xp+1'); last[('xp',uid)]=now
        return
    cmd=low[5:].strip(); raw=s[5:].strip(); parts=cmd.split(maxsplit=1); op=parts[0] if parts else 'помощь'; arg=parts[1] if len(parts)>1 else ''
    if op in ('помощь','help'): await m.answer(HELP)
    elif op in ('профиль','баланс'):
        await m.answer(f'🌱 {m.from_user.first_name}\n🪙 Зундакоины: {u["coins"]}\n⭐ Уровень: {1+u["xp"]//20} (опыт {u["xp"]})\n💚 Репутация: {u["rep"]}\n💍 Партнёр: {u["partner"] or "нет"}')
    elif op in ('работа','ежедневка'):
        field='work' if op=='работа' else 'daily'; delay=3600 if field=='work' else 86400; amount=random.randint(10,30) if field=='work' else 100
        if now-u[field]<delay: await m.answer(f'Подожди ещё {(delay-now+u[field]+59)//60} мин., дзун!')
        else: update(uid,f'{field}=?, coins=coins+?',(now,amount)); await m.answer(f'🪙 +{amount} зундакоинов!')
    elif op=='топ':
        rows=db.execute('SELECT id,coins FROM users ORDER BY coins DESC LIMIT 10').fetchall(); await m.answer('🏆 Топ по монетам:\n'+'\n'.join(f'{i+1}. ID {r["id"]}: {r["coins"]}' for i,r in enumerate(rows)))
    elif op=='магазин': await m.answer('🛒 Листочек — 50 монет. Команда: зунда купить')
    elif op=='купить':
        if u['coins']<50: await m.answer('Не хватает монет!')
        else: update(uid,'coins=coins-50,item=item+1'); await m.answer('🍃 Куплен листочек!')
    elif op=='инвентарь': await m.answer(f'🍃 Листочки: {u["item"]}')
    elif op=='монетка': await m.answer(random.choice(['🪙 Орёл!','🪙 Решка!']))
    elif op in ('арт','песня','музыка'):
        kind='art' if op=='арт' else 'song'; rows=db.execute('SELECT * FROM media WHERE kind=?',(kind,)).fetchall()
        if op=='музыка': await m.answer('🎵 '+(', '.join(r['name'] for r in rows) or 'Библиотека пуста.')); return
        if arg: rows=[r for r in rows if r['name'].lower()==arg]
        if not rows: await m.answer('Пока нет такого файла в библиотеке, дзун!'); return
        r=random.choice(rows)
        if kind=='art': await m.answer_photo(r['file'])
        else: await m.answer_audio(r['file'],caption=r['name'])
    elif op=='добавить':
        if uid!=ADMIN: return
        if not m.reply_to_message: await m.answer('Ответь командой на фото или аудио.'); return
        p=arg.split(maxsplit=1); reply=m.reply_to_message
        if len(p)!=2 or p[0] not in ('арт','песню'): await m.answer('зунда добавить арт НАЗВАНИЕ / зунда добавить песню НАЗВАНИЕ'); return
        if p[0]=='арт' and reply.photo: kind='art'; fid=reply.photo[-1].file_id
        elif p[0]=='песню' and reply.audio: kind='song'; fid=reply.audio.file_id
        else: await m.answer('Нужно фото или аудио нужного типа.'); return
        db.execute('INSERT INTO media(kind,name,file) VALUES(?,?,?)',(kind,p[1],fid)); db.commit(); await m.answer('Добавлено! Проверь, что арт безопасный (SFW).')
    elif op=='ии':
        if not client: await m.answer('Нужен ключ OPENROUTER_API_KEY в настройках хостинга.'); return
        set_ai(uid,1); await m.answer('Зунда-а! 💚 Я Зунда, твоя зелёная подружка, дзун! Пиши мне. Выключить: зунда стоп.')
    elif op=='стоп': set_ai(uid,0); await m.answer('До встречи, дзун!')
    elif op in ('репутация','брак','дуэль'):
        target=m.reply_to_message.from_user if m.reply_to_message else None
        if not target or target.is_bot or target.id==uid: await m.answer('Ответь на сообщение другого участника.'); return
        t=target.id; tu=user(t)
        if op=='репутация': update(t,'rep=rep+1'); await m.answer('💚 Репутация +1!')
        elif op=='дуэль': await m.answer(f'⚔️ Победитель: {random.choice([m.from_user.first_name,target.first_name])}')
        elif u['partner'] or tu['partner']: await m.answer('Кто-то уже в браке.')
        else: db.execute('INSERT OR REPLACE INTO proposals VALUES(?,?)',(uid,t)); db.commit(); await m.answer('💍 Для согласия: зунда согласен (ответом на сообщение предложения).')
    elif op=='согласен':
        r=db.execute('SELECT id FROM proposals WHERE target=?',(uid,)).fetchone()
        if not r: await m.answer('Нет предложения.'); return
        t=r[0]; other=user(t)
        if u['partner'] or other['partner']: await m.answer('Кто-то уже в браке.'); return
        update(uid,'partner=?',(t,)); update(t,'partner=?',(uid,)); db.execute('DELETE FROM proposals WHERE id IN (?,?)',(uid,t)); db.commit(); await m.answer('💍 Поздравляю с браком!')
    elif op=='развод':
        if u['partner']: update(u['partner'],'partner=NULL'); update(uid,'partner=NULL'); await m.answer('Брак расторгнут.')
        else: await m.answer('Ты не в браке.')
    else: await m.answer('Не знаю команду, дзун! Напиши зунда помощь.')

async def main():
    bot=Bot(os.environ['BOT_TOKEN']); await dp.start_polling(bot)
if __name__=='__main__': asyncio.run(main())
