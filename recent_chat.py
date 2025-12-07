import asyncio
from datetime import datetime, timedelta, timezone

from telethon.sync import TelegramClient
from asyncio.exceptions import IncompleteReadError

# --- 用户配置区 ---
# 1. 填入你的 Telegram API 信息
API_ID = 36723144  # 替换成你的 API ID
API_HASH = 'c9b954e56247f14cf0b137cd4501a928'  # 替换成你的 API HASH
PHONE_NUMBER = '+8801626318265'  # 替换成你的手机号

# 2. 为这个会话起一个名字，会生成一个 .session 文件
SESSION_NAME = 'my_account'

# 3. (关键步骤) 代理设置
# 如果你直接连接失败 (出现 IncompleteReadError), 请取消下面这几行的注释并填入你的代理信息
# 绝大多数情况下，你需要开启代理才能成功连接。
PROXY_SETTINGS = {
    'proxy_type': 'socks5',      # 代理类型, 通常是 'socks5'
    'addr': '127.0.0.1',         # 代理服务器地址 (如果是本机软件, 通常是 127.0.0.1)
    'port': 7891,                # 代理服务器端口 (例如 Clash 可能是 7890, V2RayN 可能是 1080)
    # 'username': 'proxy_user',  # 如果你的代理需要用户名
    # 'password': 'proxy_pass'   # 如果你的代理需要密码
}

# 如果你确定不需要代理，可以保持下面这行为激活状态
# PROXY_SETTINGS = None
# --- 配置区结束 ---


async def main():
    """
    主函数，用于连接Telegram并获取最近三天的消息。
    """
    print("正在初始化 Telegram 客户端...")

    # 使用 with 语句可以确保客户端在结束时自动断开连接
    # 这里会根据 PROXY_SETTINGS 是否被设置来决定是否使用代理
    client = TelegramClient(SESSION_NAME, API_ID, API_HASH, proxy=PROXY_SETTINGS)
    await client.start(phone=PHONE_NUMBER)
    
    # 2. 显式调用 start 并传入手机号，然后使用 async with 上下文
    async with client:
                
        me = await client.get_me()
        print(f"成功登录账号: {me.first_name} (@{me.username})\n")

        # 计算三天前的时间点 (使用带时区的UTC时间，以确保准确性)
        three_days_ago = datetime.now(timezone.utc) - timedelta(days=3)
        print(f"将获取从 {three_days_ago.strftime('%Y-%m-%d %H:%M:%S')} 至今的消息...\n")

        # 遍历所有的对话 (私聊, 群组, 频道)
        async for dialog in client.iter_dialogs():
            print(f"--- 正在检查聊天: '{dialog.name}' (ID: {dialog.id}) ---")
            
            message_found = False
            # 遍历每个对话中的消息，从最新的一条开始
            # limit=100 表示每个对话最多检查最近的100条消息
            async for message in client.iter_messages(dialog.id, limit=100):
                # 如果消息是文本消息且日期在三天内
                if message.date > three_days_ago:
                    if not message.text: # 跳过非文本消息 (如图片、文件)
                        continue

                    message_found = True
                    # 获取发件人信息
                    sender_name = "未知"
                    if message.sender:
                        sender_name = getattr(message.sender, 'first_name', '') or \
                                      getattr(message.sender, 'username', 'N/A')

                    # 格式化输出
                    timestamp = message.date.astimezone().strftime('%Y-%m-%d %H:%M')
                    prefix = "我: " if message.out else f"{sender_name}: "
                    
                    # 先处理文本，移除换行符
                    cleaned_text = message.text.replace('\n', ' ')
                    # 然后在 f-string 中使用处理好的变量
                    print(f"  [{timestamp}] {prefix}{cleaned_text}")

                else:
                    # 因为消息是按时间倒序排列的，一旦遇到一条比三天前还早的，
                    # 就可以停止检查这个对话了。
                    break
            
            if not message_found:
                print("  (此聊天在近三天内无新消息)")
            
            print("-" * (len(dialog.name) + 28) + "\n")
            # 短暂休眠一下，避免请求过于频繁
            await asyncio.sleep(0.5)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except IncompleteReadError:
        print("\n\n错误: 连接被服务器中断 (IncompleteReadError)。")
        print("这几乎可以肯定是由于网络限制 (DPI) 导致的。")
        print("请检查脚本顶部的 'PROXY_SETTINGS' 部分，取消注释并填入你正确的代理信息后重试。")
    except Exception as e:
        print(f"\n发生了一个未预料的错误: {e}")