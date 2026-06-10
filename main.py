import os
import logging
import asyncio
from datetime import datetime, timedelta
import pytz
import yfinance as yf
from telegram import Update
from telegram.ext import Application, CommandHandler, ContextTypes

# Enable structured logging
logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s', 
    level=logging.INFO
)
logger = logging.getLogger(__name__)

# Core Configurations
EAT = pytz.timezone('Africa/Nairobi')

# Session Definition Window Constraints (Start Hour, End Hour) in EAT
SESSIONS = {
    'asian': {'start': 1, 'end': 12},
    'london': {'start': 11, 'end': 20},
    'newyork': {'start': 16, 'end': 1}  # Crosses midnight
}

# Thread-safe global monitoring dictionary
# Structure: { chat_id: { symbol: Task } }
active_monitors = {}

def clean_symbol(input_sym: str) -> tuple:
    """Normalizes raw user tokens into valid Yahoo Finance tickers."""
    sym = input_sym.strip().upper()
    if sym in ['GOLD', 'XAUUSD', 'XAU']:
        return 'GC=F', 'commodity'
    if sym.endswith('JPY'):
        return f"{sym}=X", 'jpy'
    return f"{sym}=X", 'forex'

def calculate_pips(high: float, low: float, asset_type: str) -> float:
    """Calculates volatility range sizes accurately by asset class."""
    diff = high - low
    if asset_type == 'jpy':
        return diff * 100
    elif asset_type == 'commodity':
        return diff
    return diff * 10000

def get_session_bounds(now_eat: datetime, start_hour: int, end_hour: int) -> tuple:
    """
    Calculates the exact calendar start and end times for the most recent
    completed or currently active session instance.
    """
    current_date = now_eat.date()
    
    if start_hour < end_hour:
        # Standard same-day session (Asian / London)
        start_time = EAT.localize(datetime.combine(current_date, datetime.min.time())).replace(hour=start_hour)
        end_time = EAT.localize(datetime.combine(current_date, datetime.min.time())).replace(hour=end_hour)
        
        # If the current time is before today's session start, look back to yesterday's instance
        if now_eat < start_time:
            start_time -= timedelta(days=1)
            end_time -= timedelta(days=1)
    else:
        # Cross-midnight session (New York)
        if now_eat.hour >= start_hour:
            # We are inside or past the start of today's session
            start_time = EAT.localize(datetime.combine(current_date, datetime.min.time())).replace(hour=start_hour)
            end_time = EAT.localize(datetime.combine(current_date + timedelta(days=1), datetime.min.time())).replace(hour=end_hour)
        else:
            # We are in the early morning hours, catching the tail-end of yesterday's session
            start_time = EAT.localize(datetime.combine(current_date - timedelta(days=1), datetime.min.time())).replace(hour=start_hour)
            end_time = EAT.localize(datetime.combine(current_date, datetime.min.time())).replace(hour=end_hour)
            
    return start_time, end_time

async def fetch_market_data(ticker: str) -> any:
    """Offloads synchronous yfinance network requests to an isolated thread."""
    return await asyncio.to_thread(
        yf.download, ticker, period="3d", interval="15m", progress=False
    )

async def monitor_breakout(context: ContextTypes.DEFAULT_TYPE, chat_id: int, symbol: str, high_target: float, low_target: float, ticker: str):
    """Asynchronous background loop checking real-time price boundaries."""
    logger.info(f"Launched tracking engine for {symbol} in chat {chat_id}")
    
    try:
        while True:
            # Offload live pricing query to thread to keep the main event loop responsive
            live_df = await asyncio.to_thread(yf.download, ticker, period="1d", interval="1m", progress=False)
            
            if not live_df.empty:
                current_price = float(live_df['Close'].iloc[-1].iloc[0] if hasattr(live_df['Close'].iloc[-1], 'iloc') else live_df['Close'].iloc[-1])
                
                if current_price > high_target:
                    await context.bot.send_message(
                        chat_id=chat_id,
                        text=f"🚀 **BREAKOUT ALERT: {symbol}**\nPrice (`{current_price:.5f}`) has smashed **ABOVE** the ceiling level of `{high_target:.5f}`!"
                    )
                    break  # Clear loop resources instantly upon breakout execution
                    
                if current_price < low_target:
                    await context.bot.send_message(
                        chat_id=chat_id,
                        text=f"🩸 **BREAKOUT ALERT: {symbol}**\nPrice (`{current_price:.5f}`) has smashed **BELOW** the floor level of `{low_target:.5f}`!"
                    )
                    break  # Clear loop resources instantly upon breakout execution
            
            await asyncio.sleep(45)  # Optimized to 45s intervals to mitigate anti-scraping IP bans
    except asyncio.CancelledError:
        logger.info(f"Tracking loop for {symbol} was explicitly terminated by user command overwrite.")
    except Exception as e:
        logger.error(f"Error encountered in monitoring loop for {symbol}: {e}")
    finally:
        # Self-cleanup from tracking registration mapping upon termination
        if chat_id in active_monitors and symbol in active_monitors[chat_id]:
            active_monitors[chat_id].pop(symbol, None)

async def session_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Processes /asian, /london, and /newyork session range requests."""
    if not update.message or not update.message.text:
        return
        
    cmd = update.message.text.split()
    if len(cmd) < 3 or cmd[1].lower() != 'range':
        await update.message.reply_text("❌ **Format Error.**\nUse: `/[session] range [asset]`\nExample: `/london range eurusd`")
        return
        
    session_name = cmd[0].replace('/', '').lower()
    symbol_input = cmd[2].upper()
    chat_id = update.effective_chat.id
    
    if session_name not in SESSIONS:
        return

    await update.message.reply_text(f"⏳ Processing historical {session_name.capitalize()} segment parameters for {symbol_input} (EAT Timezone)...")
    
    ticker, asset_type = clean_symbol(symbol_input)
    df = await fetch_market_data(ticker)
    
    if df.empty:
        await update.message.reply_text("❌ **Data Fetch Error.** Verify asset spelling or check if market is open.")
        return
        
    df = df.tz_convert(EAT)
    now_eat = datetime.now(EAT)
    start_bound, end_bound = get_session_bounds(now_eat, SESSIONS[session_name]['start'], SESSIONS[session_name]['end'])
    
    # Isolate precision timeframe rows falling inside calculated target dates/hours
    session_data = df[(df.index >= start_bound) & (df.index < end_bound)]
    
    if session_data.empty:
        await update.message.reply_text("❌ **No data records found inside session boundaries.** Retrying later.")
        return
        
    high = float(session_data['High'].max().iloc[0] if hasattr(session_data['High'].max(), 'iloc') else session_data['High'].max())
    low = float(session_data['Low'].min().iloc[0] if hasattr(session_data['Low'].min(), 'iloc') else session_data['Low'].min())
    pip_range = calculate_pips(high, low, asset_type)
    metric = "Points" if asset_type == 'commodity' else "Pips"
    
    response = (
        f"📊 **{session_name.upper()} SESSION CONFIGURATION ({symbol_input})**\n"
        f"📅 *Window:* {start_bound.strftime('%Y-%m-%d %H:%M')} to {end_bound.strftime('%H:%M')} EAT\n\n"
        f"🟢 **Session High:** `{high:.5f}`\n"
        f"🔴 **Session Low:** `{low:.5f}`\n"
        f"📐 **Calculated Range:** `{pip_range:.1f}` {metric}\n\n"
        f"👁️ *Live parallel tracking radar auto-activated for these coordinates.*"
    )
    await update.message.reply_text(response)
    
    # Smart overwrite logic preventing duplicate running loops
    if chat_id in active_monitors and symbol_input in active_monitors[chat_id]:
        active_monitors[chat_id][symbol_input].cancel()
        
    loop_task = asyncio.create_task(monitor_breakout(context, chat_id, symbol_input, high, low, ticker))
    if chat_id not in active_monitors:
        active_monitors[chat_id] = {}
    active_monitors[chat_id][symbol_input] = loop_task

async def custom_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Processes manual breakout parameters: /custom [asset] [high] [low]"""
    if not update.message or not update.message.text:
        return
        
    cmd = update.message.text.split()
    if len(cmd) != 4:
        await update.message.reply_text("❌ **Format Error.**\nUse: `/custom [asset] [high] [low]`\nExample: `/custom eurusd 1.0850 1.0810`")
        return
        
    symbol_input = cmd[1].upper()
    chat_id = update.effective_chat.id
    
    try:
        high_target = float(cmd[2])
        low_target = float(cmd[3])
    except ValueError:
        await update.message.reply_text("❌ **Input Error.** High and Low boundaries must be numeric values.")
        return
        
    ticker, asset_type = clean_symbol(symbol_input)
    pip_range = calculate_pips(high_target, low_target, asset_type)
    metric = "Points" if asset_type == 'commodity' else "Pips"
    
    response = (
        f"🎯 **CUSTOM TRADING MATRIX SECURED ({symbol_input})**\n\n"
        f"🟢 **Ceiling Target:** `{high_target:.5f}`\n"
        f"🔴 **Floor Target:** `{low_target:.5f}`\n"
        f"📐 **Custom Box Size:** `{pip_range:.1f}` {metric}\n\n"
        f"🔔 *Monitoring loop initiated. You will receive an immediate push notification on breakout.*"
    )
    await update.message.reply_text(response)
    
    if chat_id in active_monitors and symbol_input in active_monitors[chat_id]:
        active_monitors[chat_id][symbol_input].cancel()
        
    loop_task = asyncio.create_task(monitor_breakout(context, chat_id, symbol_input, high_target, low_target, ticker))
    if chat_id not in active_monitors:
        active_monitors[chat_id] = {}
    active_monitors[chat_id][symbol_input] = loop_task

async def handle_health_check(reader, writer):
    """Embedded minimal raw HTTP server task to satisfy cloud container port bindings."""
    response = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK"
    try:
        writer.write(response)
        await writer.drain()
    except Exception:
        pass
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass

async def main():
    # Pull Token securely from environment variables
    TOKEN = os.environ.get('TELEGRAM_BOT_TOKEN', '8837521194:AAFZLY-d20o0tLYsTO_T4HDVPAr5kTiABA')
    
    # Initialize the engine application
    application = Application.builder().token(TOKEN).build()
    
    application.add_handler(CommandHandler("asian", session_handler))
    application.add_handler(CommandHandler("london", session_handler))
    application.add_handler(CommandHandler("newyork", session_handler))
    application.add_handler(CommandHandler("custom", custom_handler))
    
    # Launch the lightweight web keep-alive server to bypass Render sleep modes
    port = int(os.environ.get("PORT", 8000))
    server = await asyncio.start_server(handle_health_check, '0.0.0.0', port)
    logger.info(f"Web keep-alive listener bound successfully to port: {port}")
    
    async with server:
        # Initialize bot components and begin network polling loops
        await application.initialize()
        await application.start()
        logger.info("Bot infrastructure tracking markets under EAT configurations successfully.")
        await application.updater.start_polling()
        
        # Keep application running continuously
        while True:
            await asyncio.sleep(3600)

if __name__ == '__main__':
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logger.info("Application shutting down smoothly.")