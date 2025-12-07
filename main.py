import asyncio
import sqlite3
import os
import random
import yaml
import aiosqlite
import logging
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional, Tuple


from telethon import TelegramClient, events
from telethon.tl.types import User, Chat, Channel, Message
from telethon.errors.rpcerrorlist import (
    FloodWaitError, UserPrivacyRestrictedError, ChatWriteForbiddenError,
    PeerFloodError, UserIsBlockedError
)

# 导入新的人设模块和我们自己的聊天工具
from personas import Persona, ALL_PERSONAS
from chat_utils import chat_with_openai, format_history_for_query


def setup_logging():
    # 1. 定义日志格式
    log_format = '%(asctime)s - %(levelname)s - [%(name)s] - %(message)s'
    formatter = logging.Formatter(log_format)

    # 2. 移除根 Logger 现有的所有 Handler (防止重复打印)
    root_logger = logging.getLogger()
    for handler in root_logger.handlers[:]:
        root_logger.removeHandler(handler)

    # 3. 设置文件 Handler (写入 bot.log)
    file_handler = logging.FileHandler("bot.log", encoding='utf-8')
    file_handler.setFormatter(formatter)
    file_handler.setLevel(logging.DEBUG) # 文件里我们希望记录尽可能多的细节

    # 4. 设置控制台 Handler (输出到屏幕)
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)
    console_handler.setLevel(logging.INFO) # 屏幕上只看 INFO，免得刷屏太快

    # 5. 配置根 Logger
    root_logger.setLevel(logging.INFO) # 默认捕获 INFO 及以上
    root_logger.addHandler(file_handler)
    root_logger.addHandler(console_handler)

    # 6. 【关键】单独调整 Telethon 的日志级别
    # 这样你就能在 bot.log 里看到 Session 是否读取、网络连接状态了
    logging.getLogger('telethon').setLevel(logging.DEBUG)
    
    # 如果觉得 asyncio 的调试信息太烦，可以把它们关掉
    logging.getLogger('asyncio').setLevel(logging.WARNING)

setup_logging()

# --- 1. 配置加载模块 (无变化) ---
def load_config(config_file="config.yaml") -> Dict[str, Any]:
    if not os.path.exists(config_file):
        raise FileNotFoundError(f"配置文件 {config_file} 未找到。")
    with open(config_file, 'r', encoding='utf-8') as f:
        return yaml.safe_load(f)

# --- 2. 数据库管理模块 (DatabaseManager) - 稍作调整以适应新结构 ---
class DatabaseManager:
    def __init__(self, db_file: str):
        self.db_file = db_file
        self.conn: Optional[aiosqlite.Connection] = None

    async def connect(self):
        # 使用 aiosqlite 进行异步数据库操作
        self.conn = await aiosqlite.connect(self.db_file)
        self.conn.row_factory = sqlite3.Row
        await self._create_tables()

    async def close(self):
        if self.conn:
            await self.conn.close()

    async def _create_tables(self):
        async with self.conn.cursor() as cursor:
            # 表结构保持不变
            await cursor.execute('''
                CREATE TABLE IF NOT EXISTS accounts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, phone TEXT UNIQUE NOT NULL, api_id INTEGER NOT NULL,
                    api_hash TEXT NOT NULL, session_name TEXT NOT NULL, persona_key TEXT NOT NULL
                )''')
            await cursor.execute('''
                CREATE TABLE IF NOT EXISTS personas (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, key TEXT UNIQUE NOT NULL, name TEXT NOT NULL,
                    background TEXT NOT NULL
                )''')
            await cursor.execute('''
                CREATE TABLE IF NOT EXISTS chats (
                    id INTEGER PRIMARY KEY, type TEXT NOT NULL, title TEXT, date DATETIME DEFAULT CURRENT_TIMESTAMP
                )''')
            await cursor.execute('''
                CREATE TABLE IF NOT EXISTS contacts (
                    id INTEGER PRIMARY KEY, username TEXT, first_name TEXT, last_name TEXT, phone TEXT,
                    notes TEXT, is_scammer BOOLEAN DEFAULT FALSE, date DATETIME DEFAULT CURRENT_TIMESTAMP
                )''')
            await cursor.execute('''
                CREATE TABLE IF NOT EXISTS messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, account_id INTEGER NOT NULL, chat_id INTEGER NOT NULL,
                    message_id INTEGER NOT NULL, contact_id INTEGER, text TEXT, timestamp DATETIME NOT NULL,
                    is_outgoing BOOLEAN NOT NULL,
                    FOREIGN KEY (account_id) REFERENCES accounts (id), FOREIGN KEY (chat_id) REFERENCES chats (id),
                    FOREIGN KEY (contact_id) REFERENCES contacts (id), UNIQUE(account_id, chat_id, message_id)
                )''')
        await self.conn.commit()

    async def register_persona(self, persona: Persona):
        """从 Persona 对象注册或更新人设"""
        async with self.conn.cursor() as cursor:
            await cursor.execute("SELECT id FROM personas WHERE key = ?", (persona.key,))
            if await cursor.fetchone():
                await cursor.execute(
                    "UPDATE personas SET name=?, background=? WHERE key=?",
                    (persona.name, persona.background, persona.key)
                )
            else:
                await cursor.execute(
                    "INSERT INTO personas (key, name, background) VALUES (?, ?, ?)",
                    (persona.key, persona.name, persona.background)
                )
        await self.conn.commit()

    # DatabaseManager 的其他方法 (register_account, get_or_create_entity, log_message, get_conversation_history) 保持不变
    async def register_account(self, acc_config: Dict[str, Any]) -> int:
        phone = acc_config['phone']
        session_name = f"session_{phone.replace('+', '')}"
        async with self.conn.cursor() as cursor:
            await cursor.execute("SELECT id FROM accounts WHERE phone = ?", (phone,))
            row = await cursor.fetchone()
            if row: return row['id']
            await cursor.execute(
                "INSERT INTO accounts (phone, api_id, api_hash, session_name, persona_key) VALUES (?, ?, ?, ?, ?)",
                (phone, acc_config['api_id'], acc_config['api_hash'], session_name, acc_config['persona_key'])
            )
            await self.conn.commit()
            return cursor.lastrowid

    async def get_or_create_entity(self, entity: User | Chat | Channel) -> Tuple[str, int]:
        entity_id = entity.id
        entity_type = ""
        async with self.conn.cursor() as cursor:
            if isinstance(entity, User):
                entity_type = "contact"
                await cursor.execute("SELECT id FROM contacts WHERE id = ?", (entity_id,))
                if not await cursor.fetchone():
                    await cursor.execute(
                        "INSERT INTO contacts (id, username, first_name, last_name, phone) VALUES (?, ?, ?, ?, ?)",
                        (entity_id, entity.username, entity.first_name, entity.last_name, entity.phone)
                    )
            else:
                entity_type = "chat"
                chat_type = 'private' if hasattr(entity, 'is_private') and entity.is_private else 'group' if hasattr(entity, 'is_group') and entity.is_group else 'channel'
                await cursor.execute("SELECT id FROM chats WHERE id = ?", (entity_id,))
                if not await cursor.fetchone():
                    await cursor.execute("INSERT INTO chats (id, type, title) VALUES (?, ?, ?)", (entity_id, chat_type, getattr(entity, 'title', '')))
        await self.conn.commit()
        return entity_type, entity_id

    async def log_message(self, account_id: int, chat_id: int, msg: Message, is_outgoing: bool = False, contact_id: Optional[int] = None):
        try:
            async with self.conn.cursor() as cursor:
                await cursor.execute(
                    "INSERT INTO messages (account_id, chat_id, message_id, contact_id, text, timestamp, is_outgoing) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (account_id, chat_id, msg.id, contact_id, msg.text, msg.date, is_outgoing)
                )
            await self.conn.commit()
        except sqlite3.IntegrityError:
            pass

    async def get_conversation_history(self, account_id: int, chat_id: int, limit: int = 20) -> List[Dict]:
        async with self.conn.cursor() as cursor:
            await cursor.execute("""
                SELECT m.text, m.is_outgoing, c.first_name, c.username
                FROM messages m
                LEFT JOIN contacts c ON m.contact_id = c.id
                WHERE m.account_id = ? AND m.chat_id = ?
                ORDER BY m.timestamp DESC LIMIT ?
            """, (account_id, chat_id, limit))
            rows = await cursor.fetchall()
            return [dict(row) for row in reversed(rows)]

    async def get_account_details(self, account_id: int) -> Optional[Dict]:
        async with self.conn.cursor() as cursor:
            await cursor.execute("SELECT * FROM accounts WHERE id = ?", (account_id,))
            row = await cursor.fetchone()
            return dict(row) if row else None

    async def is_user_in_cooldown(self, account_id: int, contact_id: int, hours: int = 24) -> bool:
            """检查过去 X 小时内是否已经给这个 Contact 发送过消息"""
            time_threshold = datetime.now() - timedelta(hours=hours)
            async with self.conn.cursor() as cursor:
                # 检查是否有 outgoing (is_outgoing=1) 的消息记录
                await cursor.execute('''
                    SELECT id FROM messages 
                    WHERE account_id = ? AND contact_id = ? AND is_outgoing = 1 AND timestamp > ?
                    LIMIT 1
                ''', (account_id, contact_id, time_threshold))
                row = await cursor.fetchone()
                return row is not None


# --- 3. LLM 管理模块 (LLMManager) ---
class LLMManager:
    def __init__(self, llm_config: Dict):
        if not llm_config:
            raise ValueError("LLM configuration is missing.")
        self.config = llm_config
        self.model = self.config['default_model']
        self.is_reasoning = self.config.get('is_reasoning', False)

    async def generate_response(
        self,
        persona: Persona,
        history: List[Dict],
        new_message: str,
        contact_name: Optional[str] = None,
        is_opener: bool = False  # <--- 新增参数
    ) -> Optional[str]:

        # 提取历史记录中的最近几条，避免 prompt 过长
        history_text = format_history_for_query(history[-10:], new_message) # 只看最近 10 条
        
        if is_opener:
            # --- 这是为生成开场白设计的全新Prompt ---
            system_prompt = (
                f"你是一个Telegram用户。你的背景设定如下：\n{persona.background}\n"
                "任务：根据以下主题发起私聊。\n"
                "【严格限制】：\n"
                "1. 必须极短！不超过15个字。\n"
                "2. 就像随手发的消息，不要像书面语。\n"
                "3. 绝对不要用你好/您好这种客套话，直接说事。\n"
                "4. 语气要自然、随意，甚至可以带点懒散。\n"
                f"主题: {new_message}"
            )
            # 对于开场白，我们不需要历史记录，query 就是主题本身
            query = f"请根据以上设定和主题，生成一句简短、自然的开场白。"
        else:
            # --- 这是原来的回复Prompt，我们也优化一下，强调简洁 ---
            system_prompt = (
                f"你是一个真实的Telegram用户，正在手机上打字聊天。你的设定：\n{persona.background}\n"
                f"当前正在和 {contact_name if contact_name else '群友'} 对话。\n"
                "【绝对指令 - 必须遵守】：\n"
                "1. **字数限制**：回复必须非常短！通常在 5-15 个字之间。除非必要，不要写长句。\n"
                "2. **口语化**：不要用书面语，不要用完美的语法。可以用空格代替标点。\n"
                "3. **去AI味**：\n"
                "   - 禁止使用：'收到'、'明白'、'好的'、'您'、'亲'、'正如我之前所说'。\n"
                "   - 不要复述对方的话。\n"
                "   - 不要每句话都带句号。\n"
                "   - 偶尔可以用 '嗯'、'啊'、'笑死' 等口语词。\n"
                "4. **性格**：你不是客服，也不是助手。如果对方说废话，你可以敷衍。如果对方是骗子，你要表现得像个容易上钩但又有点迷糊的普通人。\n"
                f"当前时间: {datetime.now().strftime('%H:%M')}"
            )
            query = f"对话历史：\n{history_text}\n\n对方新消息：{new_message}\n\n请回复（保持简短、像真人）："

        try:
            response_content, token_count = await asyncio.to_thread(
                chat_with_openai,
                model_name=self.model,
                query=query,
                system_message=system_prompt,
            )
            logging.info(f"LLM generated response with {token_count} tokens for {'opener' if is_opener else 'reply'}.")
            return response_content.strip().strip('"“”') # 去除可能被AI加上的引号
        except Exception as e:
            logging.error(f"Error calling LLM API via thread: {e}", exc_info=True)
            return None

# --- 4. Telegram 代理模块 (TelegramAgent) ---
class TelegramAgent:
    def __init__(self, account_id: int, config: Dict, db: DatabaseManager, orchestrator):
        self.id = account_id
        self.config = config
        self.db = db
        self.orchestrator = orchestrator
        self.client = TelegramClient(
            config['session_name'], config['api_id'], config['api_hash'],
            proxy=config.get('proxy')
        )
        self.me: Optional[User] = None
        # Agent现在直接持有Persona对象
        self.persona: Persona = ALL_PERSONAS[config['persona_key']]
        logging.info(f"Initializing agent for account ID: {self.id} ({config['phone']}) with persona '{self.persona.name}'")

    async def start(self):
        await self.client.start(phone=self.config['phone'])
        self.me = await self.client.get_me()
        logging.info(f"Agent '{self.persona.name}' (ID: {self.id}) started. User: {self.me.username}")
        self.client.add_event_handler(self.on_new_message, events.NewMessage(incoming=True))

    async def on_new_message(self, event: events.NewMessage.Event):
        await self.orchestrator.handle_event(self.id, event)

    # send_message 方法保持不变
    # ... (此处省略与上一版本完全相同的代码以保持简洁)
    async def send_message(self, chat_id: int, text: str, reply_to: Optional[int] = None) -> Optional[Message]:
        try:
            logging.info(f"Agent '{self.persona.name}': Sending to {chat_id}: '{text[:50]}...'")
            async with self.client.action(chat_id, 'typing'):
                await asyncio.sleep(random.uniform(1, 4))
            sent_msg = await self.client.send_message(chat_id, text, reply_to=reply_to)
            await self.db.log_message(self.id, chat_id, sent_msg, is_outgoing=True)
            return sent_msg
        except (UserPrivacyRestrictedError, UserIsBlockedError):
            logging.info(f"Agent '{self.persona.name}': Cannot send message to {chat_id}. User has privacy settings or blocked us.")
        except ChatWriteForbiddenError:
            logging.info(f"Agent '{self.persona.name}': Cannot write in chat {chat_id}. Not a member or muted.")
        except PeerFloodError:
            logging.info(f"Agent '{self.persona.name}': Getting PeerFloodError. Resting for a while.")
            await asyncio.sleep(3600)
        except FloodWaitError as e:
            logging.info(f"Agent '{self.persona.name}': Flood wait. Waiting for {e.seconds}s.")
            await asyncio.sleep(e.seconds + 5)
        except Exception as e:
            logging.info(f"Agent '{self.persona.name}': Unexpected error sending message: {e}")
        return None

# --- 5. 中央调度器 (AgentOrchestrator) ---
class AgentOrchestrator:
    def __init__(self, config: Dict, db: DatabaseManager, llm: LLMManager):
        self.config = config
        self.db = db
        self.llm = llm
        self.agents: Dict[int, TelegramAgent] = {}

    async def setup_agents(self):
        for persona in ALL_PERSONAS.values():
            await self.db.register_persona(persona)
        for acc_conf in self.config['accounts']:
            account_id = await self.db.register_account(acc_conf)
            full_acc_details = await self.db.get_account_details(account_id)
            full_acc_details.update({
                'api_id': acc_conf['api_id'],
                'api_hash': acc_conf['api_hash'],
                'proxy': self.config.get('proxy')
            })
            agent = TelegramAgent(account_id, full_acc_details, self.db, self)
            self.agents[account_id] = agent

    async def start(self):
        logging.info("Starting all agents...")
        await asyncio.gather(*(agent.start() for agent in self.agents.values()))
        logging.info("All agents are running.")
        asyncio.create_task(self.proactive_fishing_loop())

    async def handle_event(self, agent_id: int, event: events.NewMessage.Event):
        agent = self.agents[agent_id]
        message = event.message
        
        chat_entity = await event.get_chat()
        sender_entity = await event.get_sender()
        _, chat_id = await self.db.get_or_create_entity(chat_entity)

        # 1. 首先，处理来自指挥官的指令，这部分逻辑不变
        commander_id = self.config.get('commander', {}).get('user_id')
        if sender_entity and sender_entity.id == commander_id and event.is_private:
            await self.handle_command(agent, event.message.text)
            return
        
        # 2. 记录消息和发送者信息，这部分逻辑不变
        contact_id, contact_name = None, "Someone"
        if sender_entity and isinstance(sender_entity, User):
            _, contact_id = await self.db.get_or_create_entity(sender_entity)
            contact_name = sender_entity.first_name or sender_entity.username
        
        await self.db.log_message(agent_id, chat_id, message, is_outgoing=False, contact_id=contact_id)
        logging.info(f"[{agent.persona.name}] Received from '{contact_name}' in chat {chat_id}: '{message.text[:50]}...'")

        if event.is_group and sender_entity and not sender_entity.is_self and sender_entity.id != commander_id:
             await self._check_and_trigger_fishing(agent, chat_id, message, sender_entity, contact_id)

        # 3. 判断是否应该回复，这部分逻辑不变
        should_reply = await self._should_reply(agent, event)
        if not should_reply:
            # 如果不需要回复，就直接返回，也不标记为已读，保持未读状态
            return

        # --- 关键改动：模拟人类的阅读行为 ---
        # 4. 模拟阅读延迟：随机等待几秒钟，就像真人看到消息后点开需要时间一样。
        read_delay = random.uniform(2, 5) # 随机等待 2-5 秒
        logging.info(f"[{agent.persona.name}] Simulating reading delay of {read_delay:.1f}s before marking as read.")
        await asyncio.sleep(read_delay)

        # --- 忙碌模拟 (可选) ---
        # 10% 的概率，Agent 处于“忙碌”状态，会晚 1-5 分钟才看到消息
        if random.random() < 0.1: 
            busy_wait = random.uniform(60, 300)
            logging.info(f"[{agent.persona.name}] is busy! Ignoring message for {busy_wait:.0f}s.")
            await asyncio.sleep(busy_wait)

        # 5. 发送“已读”回执：告诉Telegram服务器，我们已经读了这条消息。
        #    对方手机上的消息状态会从一个勾(✓)变为两个勾(✓✓)。
        try:
            await agent.client.send_read_acknowledge(chat_id, max_id=message.id)
            logging.info(f"[{agent.persona.name}] Marked message {message.id} from chat {chat_id} as read.")
        except Exception as e:
            logging.warning(f"[{agent.persona.name}] Could not mark message as read. Error: {e}")
        # --- 改动结束 ---

        # --- 6. 思考与生成 (修改部分) ---
        logging.info(f"[{agent.persona.name}] Thinking...")
        
        # 先获取回复内容，再决定等待多久！(这是模拟真人的关键)
        history = await self.db.get_conversation_history(agent_id, chat_id)
        response_text = await self.llm.generate_response(agent.persona, history, message.text, contact_name)

        if not response_text:
            return

        # --- 7. 动态打字延迟算法 (核心修改) ---
        
        # 基础思考时间 (2-5秒)
        base_delay = random.uniform(2, 5)
        
        # 打字时间计算：假设真人打字速度约为每秒 2-4 个字
        # 越长的句子，打字时间越长
        typing_speed = random.uniform(0.2, 0.5) # 每个字符需要的秒数
        typing_delay = len(response_text) * typing_speed
        
        # 总延迟
        total_delay = base_delay + typing_delay
        
        logging.info(f"[{agent.persona.name}] Generated: '{response_text}'. Simulating typing for {total_delay:.1f}s...")
        
        # 在等待期间显示 "Typing..." 状态，增加真实感
        async with agent.client.action(chat_id, 'typing'):
            await asyncio.sleep(total_delay)

        # 发送
        await agent.send_message(chat_id, response_text, reply_to=message.id)


    async def handle_command(self, agent: 'TelegramAgent', command_text: str):
        """处理来自指挥官的指令"""
        logging.info(f"--- COMMAND RECEIVED from commander for agent '{agent.persona.name}': {command_text} ---")
        parts = command_text.split(' ')
        cmd = parts[0]

        try:
            if cmd == '/status':
                status_report = "--- AGENT STATUS REPORT ---\n"
                for ag in self.agents.values():
                    status_report += f"ID: {ag.id}, Name: {ag.persona.name}, Phone: {ag.config['phone']}\n"
                await agent.send_message(self.config['commander']['user_id'], status_report)

            elif cmd == '/send' and len(parts) >= 3:
                # 指令格式: /send <chat_id> <message_text>
                target_chat_id = int(parts[1])
                message_to_send = ' '.join(parts[2:])
                await agent.send_message(target_chat_id, message_to_send)
                await agent.send_message(self.config['commander']['user_id'], f"指令已执行：向 {target_chat_id} 发送了消息。")

            elif cmd == '/mark_scammer' and len(parts) == 2:
                # 指令格式: /mark_scammer <contact_id>
                contact_to_mark = int(parts[1])
                async with self.db.conn.cursor() as cursor:
                    await cursor.execute("UPDATE contacts SET is_scammer = TRUE WHERE id = ?", (contact_to_mark,))
                await self.db.conn.commit()
                await agent.send_message(self.config['commander']['user_id'], f"已将 Contact ID: {contact_to_mark} 标记为骗子。")

            elif cmd == '/start_ai_chat' and len(parts) >= 3:
                # 指令格式: /start_ai_chat <target_user_id> <开场白主题>
                # 例如: /start_ai_chat 54xxxx 假装是老同学打个招呼
                target_user_id = int(parts[1])
                initial_prompt_theme = ' '.join(parts[2:])
                
                logging.info(f"[{agent.persona.name}] Executing AI chat start. Prompt: '{initial_prompt_theme}'")
                await agent.send_message(self.config['commander']['user_id'], f"收到指令，正在为'{agent.persona.name}'生成开场白...")

                # 调用LLM生成开场白
                # 注意：因为是对话的开始，所以 history 为空列表 []
                # 我们将指令中的“开场白主题”作为 query 传给LLM，让它围绕这个主题生成第一句话
                response_text = await self.llm.generate_response(
                    persona=agent.persona,
                    history=[], # 对话历史为空
                    new_message=initial_prompt_theme, # 将指令主题作为AI思考的输入
                    is_opener=True
                )

                if response_text:
                    # AI生成成功，发送消息给目标
                    send_delay = random.uniform(5, 12)
                    logging.info(f"Generated opener: '{response_text}'. Waiting {send_delay:.1f}s before sending...")
                    await agent.send_message(self.config['commander']['user_id'], f"开场白已生成，将在约 {int(send_delay)} 秒后发送给 {target_user_id}。\n\n内容：{response_text}")
                    await asyncio.sleep(send_delay)

                    await agent.send_message(target_user_id, response_text)
                    await agent.send_message(self.config['commander']['user_id'], f"指令执行完毕！已向 {target_user_id} 发送开场白:\n\n{response_text}")
                else:
                    # AI生成失败
                    await agent.send_message(self.config['commander']['user_id'], "错误：LLM未能生成有效的回复，请检查日志。")

            else:
                await agent.send_message(
                    self.config['commander']['user_id'],
                    "未知指令。可用指令：\n"
                    "/status\n"
                    "/send <chat_id> <message>\n"
                    "/mark_scammer <contact_id>\n"
                    "/start_ai_chat <target_user_id> <主题>"
                )
        except Exception as e:
            await agent.send_message(self.config['commander']['user_id'], f"指令执行失败: {e}")

    async def _check_and_trigger_fishing(self, agent: TelegramAgent, source_chat_id: int, message: Message, target_user: User, contact_id: int):
        """
        检查群消息是否包含关键词，如果包含，则私聊发送者。
        """
        text = message.text.lower()
        monitor_config = self.config.get('monitoring', {})
        keywords = monitor_config.get('keywords', [])
        
        # 1. 关键词匹配
        if not any(k in text for k in keywords):
            return

        logging.info(f"[{agent.persona.name}] 🎣 HIT! Found keyword in chat {source_chat_id} from user {target_user.id}")

        # 2. 冷却检查 (健壮性关键：防止重复骚扰)
        cooldown = monitor_config.get('cooldown_hours', 24)
        if await self.db.is_user_in_cooldown(agent.id, contact_id, hours=cooldown):
            logging.info(f"[{agent.persona.name}] Skipping {target_user.id}: Already contacted in last {cooldown}h.")
            return

        # 3. 自身防抖 (防止多个 Agent 同时出击)
        # 简单策略：如果是多账号运行，可以加个随机概率，或者指定专门的“销售”账号
        # 这里演示简单随机延迟，避免瞬间触发风控
        delay = random.uniform(5, 15)
        logging.info(f"[{agent.persona.name}] Waiting {delay:.1f}s before engaging target...")
        await asyncio.sleep(delay)

        # 4. 生成针对性的开场白
        # 我们把对方的广告内容告诉 LLM，让它针对性地问
        prompt_theme = f"对方在一个群里发了这条广告：'{message.text}'。请你扮演求职者或感兴趣的人，向他发起私聊咨询，问问具体情况。"
        
        opener = await self.llm.generate_response(
            persona=agent.persona,
            history=[],
            new_message=prompt_theme,
            is_opener=True
        )

        if not opener:
            return

        # 5. 发起私聊 (健壮性关键：处理隐私设置)
        try:
            logging.info(f"[{agent.persona.name}] Initiating private chat with {target_user.id}...")
            await agent.send_message(target_user.id, opener)
            
            # (可选) 发送成功后通知指挥官
            # await agent.send_message(self.config['commander']['user_id'], f"已捕获目标并私聊：\n{message.text[:50]}...\n回复：{opener}")
            
        except UserPrivacyRestrictedError:
            logging.warning(f"[{agent.persona.name}] Failed: User {target_user.id} restricted non-contacts from messaging.")
        except Exception as e:
            logging.error(f"[{agent.persona.name}] Failed to PM user {target_user.id}: {e}")

    # 请将此方法添加到 AgentOrchestrator 类内部
    async def _should_reply(self, agent: TelegramAgent, event: events.NewMessage.Event) -> bool:
        """
        判断是否应该回复这条消息（被动回复逻辑）
        """
        # 1. 忽略自己发的消息
        if event.out:
            return False

        # 2. 如果是私聊 (Private Chat)
        if event.is_private:
            # 这里的逻辑是：如果是私聊，默认回复
            # (指挥官指令已经在 handle_event 开头拦截了，所以走到这里的一般是路人私聊)
            return True

        # 3. 如果是群聊 (Group Chat)
        if event.is_group:
            # 情况 A: 消息里 @ 了我
            if event.mentioned:
                return True
            
            # 情况 B: 这是一个回复消息，且回复的对象是我
            # 比如有人回复了机器人的某句话
            reply_msg = await event.get_reply_message()
            if reply_msg and reply_msg.sender_id == agent.me.id:
                return True

        # 其他情况（群里的无关闲聊）一律不回
        return False

    async def proactive_fishing_loop(self):
        """
        升级版：基于配置文件的任务调度循环。
        """
        tasks = self.config.get('proactive_tasks', [])
        if not tasks:
            logging.info("No proactive tasks configured. Fishing loop will not run.")
            return

        # 为每个任务找到对应的 agent
        task_agent_map = {}
        for agent in self.agents.values():
            for task in tasks:
                if agent.persona.key == task['persona_key']:
                    task_agent_map[task['task_name']] = agent

        logging.info(f"Found {len(task_agent_map)} agents for proactive tasks.")

        async def run_task(task_config):
            task_name = task_config['task_name']
            agent = task_agent_map.get(task_name)
            if not agent:
                logging.info(f"Warning: No agent found for task '{task_name}' with persona key '{task_config['persona_key']}'. Skipping.")
                return

            while True:
                # 计算下一次执行的随机延迟
                min_sec = task_config['min_interval_hours'] * 3600
                max_sec = task_config['max_interval_hours'] * 3600
                await asyncio.sleep(random.uniform(min_sec, max_sec))

                # 从任务配置中随机选择一个群组
                target_chat_id = random.choice(task_config['chat_ids'])
                
                # 从人设中随机选择一条诱饵消息
                bait_messages = agent.persona.bait_messages
                if not bait_messages:
                    continue
                
                message_to_send = random.choice(bait_messages)
                
                logging.info(f"\n--- PROACTIVE TASK: {task_name} ---")
                logging.info(f"Agent '{agent.persona.name}' will post a bait message in chat {target_chat_id}")
                await agent.send_message(target_chat_id, message_to_send)
                logging.info(f"--- TASK COMPLETE ---\n")

        # 为每个任务创建一个独立的、并行的协程
        await asyncio.gather(*(run_task(task) for task in tasks))

# --- 6. 主程序入口 ---
async def main():
    config = load_config()
    db = DatabaseManager(config['database']['db_file'])
    # 修改：将 llm 配置块传递给 LLMManager
    llm = LLMManager(config['llm'])
    
    await db.connect()
    
    orchestrator = AgentOrchestrator(config, db, llm)
    await orchestrator.setup_agents()
    await orchestrator.start()
    
    logging.info("Orchestrator is running. Press Ctrl+C to stop.")
    try:
        await asyncio.Event().wait()
    finally:
        await db.close()
        logging.info("Database connection closed.")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logging.info("\nShutting down...")
    except FileNotFoundError as e:
        logging.error(f"Error: {e}", exc_info=True)
    except Exception as e:
        # 修复：完整的异常日志
        logging.error(f"An unexpected error occurred: {e}", exc_info=True)