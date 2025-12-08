import asyncio
import sqlite3
import os
import random
import yaml
import aiosqlite
import logging
import json
import re
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional, Tuple
from collections import defaultdict

from telethon import TelegramClient, events
from telethon.tl.types import User, Chat, Channel, Message
from telethon.tl.functions.account import GetPrivacyRequest, SetPrivacyRequest
from telethon.tl.types import InputPrivacyKeyPhoneNumber, InputPrivacyValueDisallowAll, PrivacyValueAllowContacts, PrivacyValueAllowAll, PrivacyValueDisallowAll
from telethon.errors.rpcerrorlist import (
    FloodWaitError, UserPrivacyRestrictedError, ChatWriteForbiddenError,
    PeerFloodError, UserIsBlockedError
)

# 导入新的人设模块和我们自己的聊天工具
from personas import Persona, ALL_PERSONAS
from chat_utils import chat_with_LLM, format_history_for_query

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

    async def is_user_in_cooldown(self, account_id: int, target_user_id: int, hours: int = 24) -> bool:
        """
        修改：直接检查在过去 X 小时内，是否向该 target_user_id (即 chat_id) 发送过消息。
        """
        # 注意：这里我们假设 target_user_id 就是私聊的 chat_id
        time_threshold = datetime.now() - timedelta(hours=hours)
        async with self.conn.cursor() as cursor:
            await cursor.execute('''
                SELECT id FROM messages 
                WHERE account_id = ? 
                  AND chat_id = ?       -- 直接查 chat_id，比查 contact_id 更稳
                  AND is_outgoing = 1   -- 必须是我们发出的消息
                  AND timestamp > ?
                LIMIT 1
            ''', (account_id, target_user_id, time_threshold))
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
        message_batch: List[Dict],  # 新增：例如 [{'id': 123, 'text': '你好'}, {'id': 124, 'text': '在吗'}]
        contact_name: Optional[str] = None,
        is_opener: bool = False
        ) -> Dict[str, Any]: # 返回字典，包含 content 和 reply_to_id

        # 1. 构造当前缓冲区的消息文本
        current_msgs_text = "\n".join([f"[MsgID:{m['id']}] {m['text']}" for m in message_batch])

        # 2. 构造 Prompt
        if is_opener:
            # 这里的 prompt 做了重大调整，去掉了“懒散”，增加了“礼貌”和“求职者”的设定
            system_prompt = (
                f"你是一个正在寻找兼职机会的普通Telegram用户。你的背景设定：\n{persona.background}\n"
                "【任务】：主动发起私聊咨询。\n"
                "【场景】：你刚在群里看到了对方发布的广告，或者朋友推荐你来问问。\n"
                "【行为指南】：\n"
                "1. **态度**：表现得感兴趣、想赚外快，但不要像机器人一样客套。\n"
                "2. **内容**：直接询问核心问题（如：具体做什么？怎么结算？日结吗？）。\n"
                "3. **格式**：必须返回 JSON 格式。\n"
                f"对方广告/上下文: {current_msgs_text}\n\n"
                "【输出格式 - 必须是纯 JSON】：\n"
                "{\n"
                '  "action": "REPLY",\n'
                '  "content": "你好，群里看到的兼职，具体怎么操作？",\n'
                '  "reply_to_id": null\n'
                "}"
            )
            query = f"请生成 JSON 格式的开场白决策。"
        else:
            # 提取历史记录文本
            # 注意：这里的 history 仅作为背景上下文，message_batch 才是当前需要回应的内容
            history_text = format_history_for_query(history[-10:], "")
            system_prompt = (
                f"你是一个真实的Telegram用户。你的设定：\n{persona.background}\n"
                f"当前正在和 {contact_name if contact_name else '群友'} 对话。\n"
                "【任务目标】：\n"
                "对方连续发送了以下几条消息（带ID）。请根据对话历史和这几条新消息，决定如何回复。\n"
                "1. **判断是否回复**：如果你觉得对方话没说完，或者不需要回复，请输出 PASS。\n"
                "2. **选择引用**：如果这几条消息中，有一条特别需要针对性回应（例如对方问了具体问题），请记录其 MsgID。如果是顺着聊，可以不引用（为 null）。\n"
                "3. **内容要求**：口语化、简短、不要带AI味。\n\n"
                "【输出格式 - 必须是纯 JSON】：\n"
                "{\n"
                '  "action": "REPLY" 或 "PASS",\n'
                '  "content": "回复的内容",\n'
                '  "reply_to_id": 12345 或 null\n'
                "}"
            )

            query = (
                f"对话历史：\n{history_text}\n\n"
                f"对方刚刚连续发送的新消息：\n{current_msgs_text}\n\n"
                "请给出你的 JSON 决策："
            )

        try:
            response_content, token_count = await asyncio.to_thread(
                chat_with_LLM,
                model_name=self.model,
                query=query,
                system_prompt=system_prompt,
            )
            logging.info(f"LLM usage: {token_count} tokens.")
            
            # 清洗 markdown 代码块标记，防止 LLM 包裹 ```json ... ```
            clean_text = re.sub(r'```json\s*|\s*```', '', response_content).strip()
            
            # 尝试解析
            try:
                result = json.loads(clean_text)
            except json.JSONDecodeError:
                # 兜底：如果解析失败，假设是纯文本回复，不引用
                logging.warning(f"JSON parse failed, treating as raw text: {clean_text[:50]}...")
                if "PASS" in clean_text.upper() and len(clean_text) < 10:
                    return {"action": "PASS"}
                return {"action": "REPLY", "content": clean_text, "reply_to_id": None}

            return result

        except Exception as e:
            logging.error(f"Error calling LLM: {e}", exc_info=True)
            return {"action": "PASS"} # 出错时保守策略：不回

    async def analyze_message_intent(self, text: str) -> bool:
        """
        让 LLM 判断这条消息是否值得我们发起攻击/搭讪。
        返回: True (值得搞) / False (忽略)
        """
        system_prompt = "你是一个反诈骗/安全研究专家的助手。你的任务是筛选Telegram群组中的消息。"
        try:
            # 这里调用简单的模型即可，不用太复杂的推理
            response, _ = await asyncio.to_thread(
                chat_with_LLM,
                model_name=self.model, 
                query=f"请分析用户的消息，判断其是否为：灰产广告、兼职诈骗、博彩引流、或我们需要关注的黑产相关内容。\n如果是正常人的闲聊，或者与黑产/诈骗无关，请返回 NO。\n如果是疑似目标，请返回 YES。\n只回答 YES 或 NO，不要包含其他标点或解释。\n具体的用户消息为：{text}", 
                system_prompt=system_prompt
            )
            result = response.strip().upper()
            logging.info(f"Intent analysis result for message '{text[:30]}...': {result}")
            return "YES" in result
        except Exception as e:
            logging.error(f"Error analyzing message intent: {e}", exc_info=True)
            return False

    async def analyze_group_roles(self, chat_history_text: str) -> Dict[str, Any]:
        """
        分析群聊记录，找出广告发布者(Boss)和托(Shill)。
        返回 JSON 格式: {"boss_id": 123, "shills": [456, 789]}
        """
        system_prompt = (
            "你是一个群聊分析专家。你的任务是从一段Telegram群聊记录中分析出角色。\n"
            "记录格式为：[UserID: Name] Message\n\n"
            "请分析并提取：\n"
            "1. **Boss（广告发布者）**：发布兼职/招聘/灰产广告的人。\n"
            "2. **Shills（托）**：在下面附和说'已到账'、'真的能赚'、'私聊了'的人。\n\n"
            "请返回纯 JSON 格式，不要包含Markdown格式或其他废话：\n"
            "{\"boss_user_id\": null或数字ID, \"shill_user_ids\": [数字ID列表]}"
        )
        
        try:
            # 这里 query 传入群聊历史
            response, _ = await asyncio.to_thread(
                chat_with_LLM,
                model_name=self.model,
                query=f"请分析以下聊天记录：\n{chat_history_text}",
                system_prompt=system_prompt
            )
            # 清洗并解析 JSON
            import json
            import re
            # 尝试提取 JSON 部分
            json_match = re.search(r'\{.*\}', response.replace('\n', ''), re.DOTALL)
            if json_match:
                return json.loads(json_match.group())
            return {}
        except Exception as e:
            logging.error(f"Role analysis failed: {e}")
            return {}

    async def evaluate_scam_progress(self, chat_history_text: str) -> str:
        """
        判断当前的群聊进展是否达到了“诱捕”的最佳时机。
        返回状态：
        - ACTION: 气氛已经烘托到位（有晒单、有感谢、有FOMO情绪），建议立即出击。
        - WAIT: 还在铺垫中（只有广告，没人说话，或者托还在慢慢进场）。
        - ABORT: 看起来不像是有价值的局，或者已经结束了。
        """
        system_prompt = (
            "你是一个社会工程学专家。请分析以下Telegram群聊记录的'诈骗剧情进展'。\n"
            "判断依据：\n"
            "1. **ACTION (出击)**：如果你看到了'提现成功截图'、有人说'已到账'、'真能赚钱'、或者多人表示强烈的兴趣。这是最佳切入点。\n"
            "2. **WAIT (等待)**：如果只有发布者在发广告，或者只有零星的一两句询问，气氛还没起来。\n"
            "3. **ABORT (放弃)**：如果是完全无关的闲聊，或者广告发了很久没人理。\n\n"
            "请只返回一个单词：ACTION, WAIT, 或 ABORT。"
        )

        try:
            response, _ = await asyncio.to_thread(
                chat_with_LLM,
                model_name=self.model,
                query=f"聊天记录片段：\n{chat_history_text}",
                system_prompt=system_prompt
            )
            result = response.strip().upper()
            # 做一点简单的清洗，防止LLM返回 "Status: ACTION" 这种
            if "ACTION" in result: return "ACTION"
            if "ABORT" in result: return "ABORT"
            return "WAIT"
        except Exception as e:
            logging.error(f"Progress evaluation failed: {e}")
            return "WAIT"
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
        logging.info(f"Agent '{self.persona.name}': Connecting...")
        try:
            await self.client.connect()
        except Exception as e:
            logging.error(f"Connection failed: {e}")
            return

        if not await self.client.is_user_authorized():
            await self.client.start(phone=self.config['phone'])
        
        self.me = await self.client.get_me()
        logging.info(f"Agent '{self.persona.name}' started. User: {self.me.username}")

        # --- 🕵️‍♂️ 深度隐私诊断与强制修复 ---
        try:
            logging.info(f"Agent '{self.persona.name}': Diagnosis - Fetching current privacy rules...")
            
            # 1. 获取当前服务器上的规则
            current_rules = await self.client(GetPrivacyRequest(InputPrivacyKeyPhoneNumber()))
            
            # 2. 打印规则给用户看 (排查问题的关键)
            rules_desc = []
            for rule in current_rules.rules:
                # 翻译规则含义
                if isinstance(rule, PrivacyValueDisallowAll): r_name = "🚫 禁止所有人 (正确)"
                elif isinstance(rule, PrivacyValueAllowContacts): r_name = "⚠️ 允许联系人 (潜在泄露源)"
                elif isinstance(rule, PrivacyValueAllowAll): r_name = "❌ 允许所有人 (危险)"
                else: r_name = str(type(rule).__name__)
                rules_desc.append(r_name)
            
            logging.info(f"Agent '{self.persona.name}': Current Server Rules: {rules_desc}")

            # 3. 强制覆盖设置 (无论当前是什么，都强制重写)
            if not any(isinstance(r, PrivacyValueDisallowAll) for r in current_rules.rules):
                logging.warning(f"Agent '{self.persona.name}': Privacy not secure! Overwriting now...")
                await self.client(SetPrivacyRequest(
                    key=InputPrivacyKeyPhoneNumber(),
                    rules=[InputPrivacyValueDisallowAll()]
                ))
                logging.info(f"Agent '{self.persona.name}': ✅ Overwrite complete. Phone number is now hidden.")
            else:
                logging.info(f"Agent '{self.persona.name}': ✅ Privacy check passed. Server confirms 'DisallowAll'.")

        except Exception as e:
            logging.error(f"Agent '{self.persona.name}': Privacy setup failed: {e}", exc_info=True)
        
        self.client.add_event_handler(self.on_new_message, events.NewMessage(incoming=True))

    async def on_new_message(self, event: events.NewMessage.Event):
        await self.orchestrator.handle_event(self.id, event)

    # send_message 方法保持不变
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
        # 结构: {(agent_id, chat_id): [{'id': 123, 'text': 'xxx', 'obj': MessageObject}, ...]}
        self.msg_buffers = defaultdict(list) 
        # 结构: {(agent_id, chat_id): asyncio.Task}
        self.debounce_tasks = {}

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

        # 并非所有的消息都要加入缓冲区让 LLM 处理，这样很可能会造成 LLM 的资源浪费
        should_buffer = await self._should_reply(agent, event)
        if not should_buffer:
            return

        # 存入缓冲区：我们需要 Message ID (用于引用)、文本、以及消息对象本身(可选，用于其他操作)
        key = (agent_id, chat_id)
        self.msg_buffers[key].append({
            'id': message.id,
            'text': message.text,
            'timestamp': datetime.now(),
            'msg_obj': message # 存一下原生对象备用
        })

        # 取消旧的计时器 (防抖)
        if key in self.debounce_tasks:
            self.debounce_tasks[key].cancel()

        # 创建新计时器：等待 5-8 秒。如果期间没有新消息，就会执行 _process_buffer_batch
        delay = random.uniform(5.0, 8.0) 
        self.debounce_tasks[key] = asyncio.create_task(
            self._wait_and_process(key, delay, contact_name, chat_id)
        )
        logging.info(f"[{agent.persona.name}] Buffered msg {message.id}. Timer set for {delay:.1f}s")

    async def _wait_and_process(self, key, delay, contact_name, chat_id):
        try:
            await asyncio.sleep(delay)
            # 时间到，执行处理
            await self._process_buffered_batch(key, contact_name, chat_id)
        except asyncio.CancelledError:
            # 任务被取消（说明来了新消息），直接退出，什么都不做
            pass
        finally:
            # 清理任务字典
            self.debounce_tasks.pop(key, None)

    async def _process_buffered_batch(self, key, contact_name, chat_id):
        agent_id, _ = key
        agent = self.agents[agent_id]
        
        # 1. 取出并清空缓冲区
        batch = self.msg_buffers.pop(key, [])
        if not batch:
            return

        logging.info(f"[{agent.persona.name}] Processing batch of {len(batch)} messages from chat {chat_id}")

        # 2. 模拟阅读延迟 (Reading Delay)
        # 根据消息数量决定看多久，假装在读那一串消息
        read_time = len(batch) * random.uniform(1.0, 2.0)
        await asyncio.sleep(read_time)
        
        # 标记最后一条为已读
        try:
            last_msg = batch[-1]['msg_obj']
            await agent.client.send_read_acknowledge(chat_id, max_id=last_msg.id)
        except Exception:
            pass

        # 3. 调用 LLM (传入整个 batch)
        history = await self.db.get_conversation_history(agent_id, chat_id)
        
        # 注意：这里调用的是修改后的 generate_response，返回的是 Dict
        decision = await self.llm.generate_response(
            agent.persona, 
            history, 
            batch, # 传入列表
            contact_name
        )

        # 4. 执行决策
        if decision.get('action') == 'PASS':
            logging.info(f"[{agent.persona.name}] LLM decided to PASS (No Reply).")
            return
        
        response_text = decision.get('content', '')
        reply_to_id = decision.get('reply_to_id') # LLM 选定的引用 ID
        
        if not response_text:
            return

        # 5. 镜像延迟 (Mirroring Latency) - 放在这里！
        # 逻辑：思考时间 + 打字时间
        
        # A. 基础思考时间 (假装在想怎么回)
        think_time = random.uniform(2.0, 5.0)
        await asyncio.sleep(think_time)
        
        # B. 模拟打字 (Typing)
        # 只有真正要发消息了，才显示 typing
        async with agent.client.action(chat_id, 'typing'):
            # 计算打字耗时：根据回复内容的长度
            typing_speed = random.uniform(0.15, 0.35) # 每个字 0.15-0.35秒
            typing_duration = len(response_text) * typing_speed
            
            # 限制范围，别太短也别太长
            typing_duration = max(1.5, min(typing_duration, 12.0))
            
            # 稍微加点随机抖动
            final_wait = typing_duration + random.uniform(-0.5, 0.5)
            await asyncio.sleep(final_wait)

        # 6. 发送消息
        # 使用 LLM 指定的 reply_to_id。如果是 None，Telegram 会当作普通发送。
        logging.info(f"[{agent.persona.name}] Sending reply: '{response_text}' (ReplyTo: {reply_to_id})")
        
        # 这里需要做一个小的容错：确保 reply_to_id 是整数且有效
        if reply_to_id:
             try:
                 reply_to_id = int(reply_to_id)
             except:
                 reply_to_id = None
                 
        await agent.send_message(chat_id, response_text, reply_to=reply_to_id)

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
                response_data = await self.llm.generate_response(
                    persona=agent.persona,
                    history=[], 
                    message_batch=[{'id': 0, 'text': initial_prompt_theme}], # 适配 list 格式
                    is_opener=True
                )

                response_text = response_data.get('content')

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

        is_target = await self.llm.analyze_message_intent(message.text)
        if not is_target:
            logging.info(f"[{agent.persona.name}] LLM decided to IGNORE this message (Not a target).")
            return

        logging.info(f"[{agent.persona.name}] 🎣 HIT! Detected potential scam ad in {source_chat_id}. Starting LURKING protocol...")

        # --- 核心改变：不再立即私聊，而是启动一个后台潜伏任务 ---
        # 潜伏时间：为了测试，你可以设为 60-180秒；生产环境设为 10-30分钟 (600-1800秒)
        # 这里使用 asyncio.create_task 让他去后台跑，不阻塞当前收消息的主线程
        asyncio.create_task(self._execute_complex_fishing_task(agent, source_chat_id))


    async def _execute_complex_fishing_task(self, agent: TelegramAgent, chat_id: int):
        """
        升级版：基于剧情进展的动态监控任务
        """
        logging.info(f"[{agent.persona.name}] 🕵️ Starting DYNAMIC MONITORING protocol in chat {chat_id}...")
        
        # 配置监控参数
        max_duration = 900  # 最长监控 15 分钟
        check_interval = 45 # 每 45 秒检查一次火候
        start_time = datetime.now()
        
        is_ready_to_attack = False
        
        # --- 阶段一：动态监控循环 ---
        while (datetime.now() - start_time).seconds < max_duration:
            try:
                # 1. 抓取最近的聊天记录 (比如最近 20 条，看气氛足不足)
                # 注意：这里我们不需要太久远的历史，只需要看当下的热度
                recent_messages = []
                async for msg in agent.client.iter_messages(chat_id, limit=20):
                    if msg.text:
                        sender = await msg.get_sender()
                        name = getattr(sender, 'first_name', 'Unknown')
                        recent_messages.append(f"[{name}] {msg.text}")
                
                history_text = "\n".join(reversed(recent_messages))
                
                # 2. LLM 判断火候
                status = await self.llm.evaluate_scam_progress(history_text)
                logging.info(f"[{agent.persona.name}] 🔥 Scam Heat Status: {status}")
                
                if status == "ACTION":
                    is_ready_to_attack = True
                    break # 跳出循环，开始攻击！
                elif status == "ABORT":
                    logging.info(f"[{agent.persona.name}] LLM suggested aborting task in chat {chat_id}.")
                    return # 直接结束任务
                
                # 3. 如果是 WAIT，就继续等
                await asyncio.sleep(check_interval)
                
            except Exception as e:
                logging.warning(f"Error during monitoring loop: {e}")
                await asyncio.sleep(check_interval)

        if not is_ready_to_attack:
            logging.info(f"[{agent.persona.name}] Task timed out without reaching 'ACTION' heat level.")
            return

        # --- 阶段二：执行打击 (逻辑复用之前的，稍作调整) ---
        logging.info(f"[{agent.persona.name}] 🚀 HYPE LEVEL REACHED! Launching analysis and attack...")
        
        try:
            # 这里为了更精准，我们可以抓取更多一点的历史记录进行角色分析 (比如50条)
            full_messages = []
            async for msg in agent.client.iter_messages(chat_id, limit=50):
                 if msg.sender_id and msg.text:
                    sender = await msg.get_sender()
                    name = getattr(sender, 'first_name', 'Unknown')
                    full_messages.append(f"[{msg.sender_id}: {name}] {msg.text}")
            
            full_history_text = "\n".join(reversed(full_messages))

            # 调用之前的角色分析 (保持不变)
            analysis_result = await self.llm.analyze_group_roles(full_history_text)
            boss_id = analysis_result.get("boss_user_id")
            shill_ids = analysis_result.get("shill_user_ids", [])

            logging.info(f"[{agent.persona.name}] 🎯 Analysis Complete. Boss: {boss_id}, Shills: {shill_ids}")

            # 4. 执行打击 (Execution)
            # 4.1 打击 Boss (直接问工作)
            if boss_id:
                # 冷却检查：别重复私聊 Boss
                if not await self.db.is_user_in_cooldown(agent.id, boss_id):
                    prompt = "刚才那个广告里的工作，具体怎么操作？"
                    await self._initiate_private_chat(agent, boss_id, prompt_theme=prompt)

            # 4.2 打击托 (假装小白去验证)
            # 随机选 1 个托来问，别问太多
            if shill_ids:
                target_shill = random.choice(shill_ids)
                if target_shill != boss_id and not await self.db.is_user_in_cooldown(agent.id, target_shill):
                    # 等一会儿再问托，显得自然
                    await asyncio.sleep(random.uniform(10, 30))
                    prompt = "哥们，你刚才群里说的那个到账是真的假的？我也想做。"
                    await self._initiate_private_chat(agent, target_shill, prompt_theme=prompt)

        except Exception as e:
            logging.error(f"[{agent.persona.name}] Complex fishing task failed: {e}", exc_info=True)


    async def _initiate_private_chat(self, agent: TelegramAgent, user_id: int, prompt_theme: str):
        """辅助方法：封装私聊发起的逻辑"""
        try:
            # 注意：我们将 prompt_theme 包装成 list 传给 message_batch，匹配参数定义
            response_data = await self.llm.generate_response(
                persona=agent.persona,
                history=[],
                message_batch=[{'id': 0, 'text': prompt_theme}], # 适配 list 格式
                is_opener=True
            )
            
            # 解析字典
            opener_content = response_data.get('content')
            
            if opener_content:
                logging.info(f"[{agent.persona.name}] 🔫 Engaging User {user_id}...")
                await agent.send_message(user_id, opener_content)
                
        except Exception as e:
            logging.error(f"Failed to msg {user_id}: {e}")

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