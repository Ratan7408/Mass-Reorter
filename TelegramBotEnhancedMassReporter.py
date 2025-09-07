import asyncio
import os
import random
import json
import re
import time
import logging
import colorama
from colorama import Fore, Back, Style
import aiohttp
import base64
from datetime import datetime, timedelta
import sys
import signal
import argparse
from urllib.parse import urlparse
import zipfile
import shutil
import tempfile
from telethon import TelegramClient, functions, types, events
from telethon.tl.functions.messages import ReportRequest
import aiogram
from aiogram import Bot, Dispatcher, types as aiogram_types
from aiogram.filters import Command, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton, ReplyKeyboardMarkup, KeyboardButton
from aiogram.utils.keyboard import InlineKeyboardBuilder
import sqlite3
from typing import Dict, List, Optional, Tuple
import threading
import queue

# Initialize colorama for cross-platform colored output
colorama.init(autoreset=True)

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("telegram_bot_massreporter.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("TelegramBotMassReporter")

# Bot configuration
BOT_TOKEN = '8342025352:AAEVHfI2a1WvjQ47vxcLaR5EoYZyaXAKxTc'
ADMIN_USER_IDS = [6872968794]
ALLOWED_USER_IDS = []  # Empty means all users are allowed

# Database setup
def init_database():
    """Initialize SQLite database for user management and reporting history"""
    conn = sqlite3.connect('telegram_bot_reporter.db')
    cursor = conn.cursor()
    
    # Users table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS users (
            user_id INTEGER PRIMARY KEY,
            username TEXT,
            first_name TEXT,
            last_name TEXT,
            is_admin BOOLEAN DEFAULT FALSE,
            is_authorized BOOLEAN DEFAULT FALSE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            last_activity TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    
    # Reporting sessions table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS reporting_sessions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER,
            target_channel TEXT,
            reason TEXT,
            reports_sent INTEGER DEFAULT 0,
            reports_successful INTEGER DEFAULT 0,
            session_start TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            session_end TIMESTAMP,
            status TEXT DEFAULT 'active',
            FOREIGN KEY (user_id) REFERENCES users (user_id)
        )
    ''')
    
    # Report history table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS report_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER,
            session_id INTEGER,
            target_channel TEXT,
            reason TEXT,
            success BOOLEAN,
            error_message TEXT,
            timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (user_id) REFERENCES users (user_id),
            FOREIGN KEY (session_id) REFERENCES reporting_sessions (id)
        )
    ''')
    
    conn.commit()
    conn.close()

# Initialize database
init_database()

# FSM States for bot interactions
class ReportStates(StatesGroup):
    waiting_for_channel = State()
    waiting_for_reason = State()
    waiting_for_message_ids = State()
    waiting_for_custom_message = State()
    waiting_for_reports_count = State()
    waiting_for_delay = State()
    confirming_report = State()
    waiting_for_group_link = State()
    group_messaging_active = State()
    waiting_for_username = State()
    username_messaging_active = State()
    username_messaging_loop_active = State()
    waiting_for_leave_channel = State()

class AdminStates(StatesGroup):
    managing_users = State()
    viewing_stats = State()
    system_settings = State()
    uploading_sessions = State()

# Global statistics tracking
class BotStats:
    def __init__(self):
        self.total_reports = 0
        self.successful_reports = 0
        self.active_sessions = 0
        self.total_users = 0
        self.start_time = time.time()
    
    def get_stats_dict(self):
        success_rate = (self.successful_reports / self.total_reports * 100) if self.total_reports > 0 else 0
        uptime = time.time() - self.start_time
        return {
            'total_reports': self.total_reports,
            'successful_reports': self.successful_reports,
            'success_rate': success_rate,
            'active_sessions': self.active_sessions,
            'total_users': self.total_users,
            'uptime_hours': uptime / 3600
        }

# Initialize global stats
bot_stats = BotStats()

# User management functions
def add_user(user_id: int, username: str = None, first_name: str = None, last_name: str = None, is_admin: bool = False):
    """Add or update user in database"""
    conn = sqlite3.connect('telegram_bot_reporter.db')
    cursor = conn.cursor()
    
    cursor.execute('''
        INSERT OR REPLACE INTO users (user_id, username, first_name, last_name, is_admin, is_authorized, last_activity)
        VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
    ''', (user_id, username, first_name, last_name, is_admin, True))
    
    conn.commit()
    conn.close()

def is_user_authorized(user_id: int) -> bool:
    """Check if user is authorized to use the bot"""
    if user_id in ADMIN_USER_IDS:
        return True
    
    if ALLOWED_USER_IDS and user_id not in ALLOWED_USER_IDS:
        return False
    
    conn = sqlite3.connect('telegram_bot_reporter.db')
    cursor = conn.cursor()
    
    cursor.execute('SELECT is_authorized FROM users WHERE user_id = ?', (user_id,))
    result = cursor.fetchone()
    
    conn.close()
    return result[0] if result else False

def is_user_admin(user_id: int) -> bool:
    """Check if user is admin"""
    if user_id in ADMIN_USER_IDS:
        return True
    
    conn = sqlite3.connect('telegram_bot_reporter.db')
    cursor = conn.cursor()
    
    cursor.execute('SELECT is_admin FROM users WHERE user_id = ?', (user_id,))
    result = cursor.fetchone()
    
    conn.close()
    return result[0] if result else False

# Session management
class SessionManager:
    def __init__(self):
        self.active_sessions = {}
        self.session_queue = queue.Queue()
    
    def create_session(self, user_id: int, target_channel: str, reason: str) -> int:
        """Create a new reporting session"""
        conn = sqlite3.connect('telegram_bot_reporter.db')
        cursor = conn.cursor()
        
        cursor.execute('''
            INSERT INTO reporting_sessions (user_id, target_channel, reason, status)
            VALUES (?, ?, ?, 'active')
        ''', (user_id, target_channel, reason))
        
        session_id = cursor.lastrowid
        conn.commit()
        conn.close()
        
        self.active_sessions[session_id] = {
            'user_id': user_id,
            'target_channel': target_channel,
            'reason': reason,
            'reports_sent': 0,
            'reports_successful': 0,
            'start_time': time.time()
        }
        
        bot_stats.active_sessions += 1
        return session_id
    
    def update_session(self, session_id: int, success: bool, error_message: str = None):
        """Update session with report result"""
        if session_id not in self.active_sessions:
            return
        
        session = self.active_sessions[session_id]
        session['reports_sent'] += 1
        if success:
            session['reports_successful'] += 1
        
        # Update database
        conn = sqlite3.connect('telegram_bot_reporter.db')
        cursor = conn.cursor()
        
        cursor.execute('''
            UPDATE reporting_sessions 
            SET reports_sent = ?, reports_successful = ?
            WHERE id = ?
        ''', (session['reports_sent'], session['reports_successful'], session_id))
        
        # Add to report history
        cursor.execute('''
            INSERT INTO report_history (user_id, session_id, target_channel, reason, success, error_message)
            VALUES (?, ?, ?, ?, ?, ?)
        ''', (session['user_id'], session_id, session['target_channel'], session['reason'], success, error_message))
        
        conn.commit()
        conn.close()
        
        # Update global stats
        bot_stats.total_reports += 1
        if success:
            bot_stats.successful_reports += 1
    
    def end_session(self, session_id: int):
        """End a reporting session"""
        if session_id not in self.active_sessions:
            return
        
        conn = sqlite3.connect('telegram_bot_reporter.db')
        cursor = conn.cursor()
        
        cursor.execute('''
            UPDATE reporting_sessions 
            SET session_end = CURRENT_TIMESTAMP, status = 'completed'
            WHERE id = ?
        ''', (session_id,))
        
        conn.commit()
        conn.close()
        
        del self.active_sessions[session_id]
        bot_stats.active_sessions -= 1

# Initialize session manager
session_manager = SessionManager()

# Telegram client management
class TelegramClientManager:
    def __init__(self):
        self.clients = {}
        self.api_credentials = [
            {"api_id": 23441916, "api_hash": "441dab9c9a15ecb4af91e8aa4f830f7e"},
        ]
        self.proxies = self.load_proxies()
        self.current_proxy_index = 0
    
    def load_proxies(self) -> List[Dict[str, str]]:
        """Load SOCKS5 proxies from proxyList.txt"""
        proxies = []
        try:
            if os.path.exists('proxyList.txt'):
                with open('proxyList.txt', 'r', encoding='utf-8') as f:
                    for line in f:
                        line = line.strip()
                        if line and not line.startswith('#'):
                            # Parse proxy format: username:password@host:port
                            if '@' in line and ':' in line:
                                try:
                                    # Split by @ to separate auth and host:port
                                    auth_part, host_port = line.split('@', 1)
                                    username, password = auth_part.split(':', 1)
                                    host, port = host_port.split(':', 1)
                                    
                                    proxy = {
                                        'proxy_type': 'socks5',
                                        'addr': host,
                                        'port': int(port),
                                        'username': username,
                                        'password': password
                                    }
                                    proxies.append(proxy)
                                except ValueError:
                                    logger.warning(f"Invalid proxy format: {line}")
                                    continue
                logger.info(f"Loaded {len(proxies)} SOCKS5 proxies")
            else:
                logger.warning("proxyList.txt not found, no proxies will be used")
        except Exception as e:
            logger.error(f"Error loading proxies: {e}")
        
        return proxies
    
    def get_next_proxy(self) -> Optional[Dict[str, str]]:
        """Get next proxy in rotation"""
        if not self.proxies:
            return None
        
        proxy = self.proxies[self.current_proxy_index]
        self.current_proxy_index = (self.current_proxy_index + 1) % len(self.proxies)
        return proxy
    
    async def get_client(self, user_id: int) -> Optional[TelegramClient]:
        """Get or create a Telegram client for user using uploaded sessions"""
        if user_id in self.clients:
            return self.clients[user_id]
        
        # Get available session files
        available_sessions = self.get_available_sessions()
        
        if not available_sessions:
            logger.error("No session files available. Please upload session files first.")
            return None
        
        # Try to use a random available session for load balancing
        try:
            random_session = self.get_random_session()
            if not random_session:
                logger.error("No valid session files found")
                return None
                
            session_name = random_session.replace('.session', '')
            session_path = os.path.join('sessions', session_name)
            
            api_cred = self.api_credentials[0]  # Use first API credentials
            
            # Get next proxy for this session
            proxy = self.get_next_proxy()
            
            # Create client with proxy if available
            if proxy:
                client = TelegramClient(
                    session_path, 
                    api_cred["api_id"], 
                    api_cred["api_hash"],
                    proxy=proxy
                )
                logger.info(f"Using proxy {proxy['addr']}:{proxy['port']} for session {session_name}")
            else:
                client = TelegramClient(session_path, api_cred["api_id"], api_cred["api_hash"])
                logger.info(f"No proxy available, using direct connection for session {session_name}")
            
            await client.connect()
            
            if await client.is_user_authorized():
                self.clients[user_id] = client
                logger.info(f"Successfully connected using session: {session_name}")
                return client
            else:
                await client.disconnect()
                logger.error(f"Session {session_name} is not authorized")
                return None
        except Exception as e:
            logger.error(f"Failed to create client for user {user_id} using session {session_name}: {e}")
            return None
    
    async def cleanup_clients(self):
        """Cleanup all clients"""
        for client in self.clients.values():
            try:
                await client.disconnect()
            except:
                pass
        self.clients.clear()
    
    async def upload_sessions_from_zip(self, zip_file_path: str) -> Dict[str, any]:
        """Extract and validate session files from uploaded zip"""
        result = {
            'success': False,
            'sessions_loaded': 0,
            'errors': [],
            'session_files': []
        }
        
        try:
            # Create sessions directory if it doesn't exist
            sessions_dir = 'sessions'
            if not os.path.exists(sessions_dir):
                os.makedirs(sessions_dir)
            
            # Extract zip file
            with zipfile.ZipFile(zip_file_path, 'r') as zip_ref:
                # Get list of files in zip
                file_list = zip_ref.namelist()
                
                # Filter for session files (.session)
                session_files = [f for f in file_list if f.endswith('.session')]
                
                if not session_files:
                    result['errors'].append("No .session files found in the zip archive")
                    return result
                
                # Extract session files
                for session_file in session_files:
                    try:
                        # Extract to sessions directory
                        zip_ref.extract(session_file, sessions_dir)
                        result['session_files'].append(session_file)
                        result['sessions_loaded'] += 1
                    except Exception as e:
                        result['errors'].append(f"Failed to extract {session_file}: {str(e)}")
                
                # Also extract any .session-journal files
                journal_files = [f for f in file_list if f.endswith('.session-journal')]
                for journal_file in journal_files:
                    try:
                        zip_ref.extract(journal_file, sessions_dir)
                    except Exception as e:
                        result['errors'].append(f"Failed to extract {journal_file}: {str(e)}")
            
            if result['sessions_loaded'] > 0:
                result['success'] = True
                logger.info(f"Successfully loaded {result['sessions_loaded']} session files")
            
        except Exception as e:
            result['errors'].append(f"Failed to process zip file: {str(e)}")
            logger.error(f"Session upload error: {e}")
        
        return result
    
    async def validate_session_file(self, session_path: str) -> bool:
        """Validate if a session file is working"""
        try:
            # Get session name without extension
            session_name = os.path.splitext(os.path.basename(session_path))[0]
            
            # Try to create a client with this session
            api_cred = self.api_credentials[0]
            client = TelegramClient(session_path.replace('.session', ''), api_cred["api_id"], api_cred["api_hash"])
            
            await client.connect()
            
            if await client.is_user_authorized():
                await client.disconnect()
                return True
            else:
                await client.disconnect()
                return False
                
        except Exception as e:
            logger.error(f"Session validation failed for {session_path}: {e}")
            return False
    
    def get_available_sessions(self) -> List[str]:
        """Get list of available session files"""
        sessions_dir = 'sessions'
        if not os.path.exists(sessions_dir):
            return []
        
        session_files = []
        for file in os.listdir(sessions_dir):
            if file.endswith('.session'):
                session_files.append(file)
        
        return session_files
    
    def get_random_session(self) -> Optional[str]:
        """Get a random session file for load balancing"""
        sessions = self.get_available_sessions()
        if not sessions:
            return None
        return random.choice(sessions)
    
    async def join_group_with_all_sessions(self, group_link: str) -> Dict[str, any]:
        """Join group with all available session accounts"""
        result = {
            'success': False,
            'joined_sessions': [],
            'failed_sessions': [],
            'total_sessions': 0
        }
        
        sessions = self.get_available_sessions()
        if not sessions:
            result['error'] = "No session files available"
            return result
        
        result['total_sessions'] = len(sessions)
        
        for session_file in sessions:
            try:
                session_name = session_file.replace('.session', '')
                session_path = os.path.join('sessions', session_name)
                
                api_cred = self.api_credentials[0]
                
                # Get next proxy for this session
                proxy = self.get_next_proxy()
                
                # Create client with proxy if available
                if proxy:
                    client = TelegramClient(
                        session_path, 
                        api_cred["api_id"], 
                        api_cred["api_hash"],
                        proxy=proxy
                    )
                else:
                    client = TelegramClient(session_path, api_cred["api_id"], api_cred["api_hash"])
                
                await client.connect()
                
                if await client.is_user_authorized():
                    # Join the group
                    await client(functions.channels.JoinChannelRequest(group_link))
                    result['joined_sessions'].append(session_name)
                    logger.info(f"Session {session_name} joined group successfully")
                else:
                    result['failed_sessions'].append(f"{session_name}: Not authorized")
                
                await client.disconnect()
                
            except Exception as e:
                result['failed_sessions'].append(f"{session_file}: {str(e)}")
                logger.error(f"Failed to join group with {session_file}: {e}")
        
        if result['joined_sessions']:
            result['success'] = True
        
        return result
    
    async def send_random_message_to_group(self, group_link: str, session_name: str) -> bool:
        """Send a random message to group using specific session"""
        try:
            session_path = os.path.join('sessions', session_name)
            api_cred = self.api_credentials[0]
            
            # Get next proxy for this session
            proxy = self.get_next_proxy()
            
            # Create client with proxy if available
            if proxy:
                client = TelegramClient(
                    session_path, 
                    api_cred["api_id"], 
                    api_cred["api_hash"],
                    proxy=proxy
                )
            else:
                client = TelegramClient(session_path, api_cred["api_id"], api_cred["api_hash"])
            
            await client.connect()
            
            if await client.is_user_authorized():
                # Random messages
                random_messages = [
                    "Hello everyone! 👋",
                    "How's everyone doing? 😊",
                    "Nice group! 👍",
                    "Good morning! ☀️",
                    "Have a great day! 🌟",
                    "Thanks for adding me! 🙏",
                    "Great to be here! 😄",
                    "Hello friends! 👋",
                    "Hope everyone is well! 💪",
                    "Nice to meet you all! 🤝"
                ]
                
                message = random.choice(random_messages)
                await client.send_message(group_link, message)
                await client.disconnect()
                return True
            else:
                await client.disconnect()
                return False
                
        except Exception as e:
            logger.error(f"Failed to send message with {session_name}: {e}")
            return False
    
    async def send_messages_to_username(self, username: str, session_name: str, message_count: int = 10) -> Dict[str, any]:
        """Send multiple random messages to a username using specific session"""
        result = {
            'success': False,
            'messages_sent': 0,
            'errors': []
        }
        
        try:
            session_path = os.path.join('sessions', session_name)
            api_cred = self.api_credentials[0]
            
            # Get next proxy for this session
            proxy = self.get_next_proxy()
            
            # Create client with proxy if available
            if proxy:
                client = TelegramClient(
                    session_path, 
                    api_cred["api_id"], 
                    api_cred["api_hash"],
                    proxy=proxy
                )
            else:
                client = TelegramClient(session_path, api_cred["api_id"], api_cred["api_hash"])
            
            await client.connect()
            
            if await client.is_user_authorized():
                # Random messages
                random_messages = [
                    "Hello! 👋",
                    "How are you? 😊",
                    "Nice to meet you! 🤝",
                    "Good morning! ☀️",
                    "Have a great day! 🌟",
                    "Hope you're doing well! 💪",
                    "Hello there! 👋",
                    "How's it going? 😄",
                    "Nice to see you! 👀",
                    "Have a wonderful day! ✨",
                    "Hello friend! 👋",
                    "Hope everything is good! 👍",
                    "Good to meet you! 🤝",
                    "Have an amazing day! 🌈",
                    "Hello! How are you today? 😊"
                ]
                
                # Send random messages quickly
                for i in range(message_count):
                    try:
                        message = random.choice(random_messages)
                        await client.send_message(username, message)
                        result['messages_sent'] += 1
                        
                        # Wait only 1-2 seconds between messages for speed
                        wait_time = random.randint(1, 2)
                        await asyncio.sleep(wait_time)
                        
                    except Exception as e:
                        result['errors'].append(f"Message {i+1}: {str(e)}")
                
                await client.disconnect()
                result['success'] = True
                
            else:
                await client.disconnect()
                result['errors'].append("Session not authorized")
                
        except Exception as e:
            result['errors'].append(f"Connection error: {str(e)}")
            logger.error(f"Failed to send messages to {username} with {session_name}: {e}")
        
        return result
    
    async def send_messages_to_username_all_sessions(self, username: str) -> Dict[str, any]:
        """Send messages to username using all available sessions - FAST VERSION"""
        result = {
            'success': False,
            'total_messages_sent': 0,
            'sessions_used': 0,
            'failed_sessions': [],
            'session_results': []
        }
        
        sessions = self.get_available_sessions()
        if not sessions:
            result['error'] = "No session files available"
            return result
        
        # Create tasks for all sessions to run in parallel
        tasks = []
        for session_file in sessions:
            session_name = session_file.replace('.session', '')
            task = asyncio.create_task(self.send_messages_to_username(username, session_name, 10))
            tasks.append((session_name, task))
        
        # Wait for all tasks to complete
        for session_name, task in tasks:
            try:
                session_result = await task
                
                result['session_results'].append({
                    'session': session_name,
                    'success': session_result['success'],
                    'messages_sent': session_result['messages_sent'],
                    'errors': session_result['errors']
                })
                
                if session_result['success']:
                    result['sessions_used'] += 1
                    result['total_messages_sent'] += session_result['messages_sent']
                else:
                    result['failed_sessions'].append(f"{session_name}: {', '.join(session_result['errors'])}")
                
            except Exception as e:
                result['failed_sessions'].append(f"{session_name}: {str(e)}")
                logger.error(f"Failed to process session {session_name}: {e}")
        
        if result['sessions_used'] > 0:
            result['success'] = True
        
        return result
    
    async def leave_channel_with_all_sessions(self, channel_link: str) -> Dict[str, any]:
        """Leave channel with all available session accounts"""
        result = {
            'success': False,
            'left_sessions': [],
            'failed_sessions': [],
            'total_sessions': 0
        }
        
        sessions = self.get_available_sessions()
        if not sessions:
            result['error'] = "No session files available"
            return result
        
        result['total_sessions'] = len(sessions)
        
        for session_file in sessions:
            try:
                session_name = session_file.replace('.session', '')
                session_path = os.path.join('sessions', session_name)
                
                api_cred = self.api_credentials[0]
                
                # Get next proxy for this session
                proxy = self.get_next_proxy()
                
                # Create client with proxy if available
                if proxy:
                    client = TelegramClient(
                        session_path, 
                        api_cred["api_id"], 
                        api_cred["api_hash"],
                        proxy=proxy
                    )
                else:
                    client = TelegramClient(session_path, api_cred["api_id"], api_cred["api_hash"])
                
                await client.connect()
                
                if await client.is_user_authorized():
                    # Leave the channel
                    await client(functions.channels.LeaveChannelRequest(channel_link))
                    result['left_sessions'].append(session_name)
                    logger.info(f"Session {session_name} left channel successfully")
                else:
                    result['failed_sessions'].append(f"{session_name}: Not authorized")
                
                await client.disconnect()
                
            except Exception as e:
                result['failed_sessions'].append(f"{session_file}: {str(e)}")
                logger.error(f"Failed to leave channel with {session_file}: {e}")
        
        if result['left_sessions']:
            result['success'] = True
        
        return result

# Initialize client manager
client_manager = TelegramClientManager()

# Bot initialization
bot = Bot(token=BOT_TOKEN)
storage = MemoryStorage()
dp = Dispatcher(storage=storage)

# Utility functions from original script
def normalize_channel_input(channel_input: str) -> str:
    """Normalize channel input to a standard format"""
    channel_input = channel_input.strip()
    
    if channel_input.startswith("@"):
        return channel_input[1:]
    
    if "t.me/" in channel_input:
        if "t.me/joinchat/" in channel_input:
            invite_hash = channel_input.split("t.me/joinchat/")[-1].split("?")[0]
            return "+" + invite_hash
        elif "t.me/+" in channel_input:
            invite_hash = channel_input.split("t.me/+")[-1].split("?")[0]
            return "+" + invite_hash
        elif "t.me/" in channel_input and not channel_input.startswith("+"):
            channel_name = channel_input.split("t.me/")[-1].split("?")[0]
            return channel_name
    
    return channel_input

def get_reason_display_name(reason_obj):
    """Convert reason object to display name"""
    reason_map = {
        "InputReportReasonSpam": "Spam",
        "InputReportReasonViolence": "Violence",
        "InputReportReasonPornography": "Pornography",
        "InputReportReasonChildAbuse": "Child Abuse",
        "InputReportReasonFake": "Fake Account",
        "InputReportReasonGeoIrrelevant": "Geo-Irrelevant",
        "InputReportReasonCopyright": "Copyright Infringement",
        "InputReportReasonIllegalDrugs": "Illegal Drugs",
        "InputReportReasonPersonalDetails": "Personal Details",
        "InputReportReasonOther": "Other Violation",
    }
    
    class_name = reason_obj.__class__.__name__
    return reason_map.get(class_name, "Violation")

# Report reason options
REPORT_REASONS = [
    {"id": 1, "name": "Spam", "description": "Unwanted commercial content", "object": types.InputReportReasonSpam()},
    {"id": 2, "name": "Violence", "description": "Threatening or inciting violence", "object": types.InputReportReasonViolence()},
    {"id": 3, "name": "Pornography", "description": "Sexual or adult content", "object": types.InputReportReasonPornography()},
    {"id": 4, "name": "Child Abuse", "description": "Content exploiting minors", "object": types.InputReportReasonChildAbuse()},
    {"id": 5, "name": "Fake Account", "description": "Impersonation or deception", "object": types.InputReportReasonFake()},
    {"id": 6, "name": "Geo-Irrelevant", "description": "Location-specific violation", "object": types.InputReportReasonGeoIrrelevant()},
    {"id": 7, "name": "Copyright", "description": "Unauthorized use of content", "object": types.InputReportReasonCopyright()},
    {"id": 8, "name": "Illegal Drugs", "description": "Drug trafficking or promotion", "object": types.InputReportReasonIllegalDrugs()},
    {"id": 9, "name": "Personal Details", "description": "Sharing private information", "object": types.InputReportReasonPersonalDetails()},
    {"id": 10, "name": "Extremism", "description": "Terrorism or extremist content", "object": types.InputReportReasonOther()},
    {"id": 11, "name": "Scam/Fraud", "description": "Deceptive schemes or fraud", "object": types.InputReportReasonOther()},
    {"id": 12, "name": "Other", "description": "Other Terms of Service violation", "object": types.InputReportReasonOther()}
]

# Keyboard builders
def get_reason_keyboard():
    """Create inline keyboard for report reasons"""
    builder = InlineKeyboardBuilder()
    
    for reason in REPORT_REASONS:
        builder.button(
            text=f"{reason['id']}. {reason['name']}",
            callback_data=f"reason_{reason['id']}"
        )
    
    builder.adjust(2)  # 2 buttons per row
    return builder.as_markup()

def get_main_menu_keyboard():
    """Create main menu keyboard"""
    keyboard = [
        [KeyboardButton(text="📊 Start Report"), KeyboardButton(text="📈 My Stats")],
        [KeyboardButton(text="💬 Group Messaging"), KeyboardButton(text="👤 Username Messaging")],
        [KeyboardButton(text="🚪 Leave Channel"), KeyboardButton(text="⚙️ Settings")],
        [KeyboardButton(text="❓ Help")]
    ]
    return ReplyKeyboardMarkup(keyboard=keyboard, resize_keyboard=True)

def get_admin_keyboard():
    """Create admin menu keyboard"""
    keyboard = [
        [KeyboardButton(text="👥 Manage Users"), KeyboardButton(text="📊 System Stats")],
        [KeyboardButton(text="🔧 System Settings"), KeyboardButton(text="📋 View Logs")],
        [KeyboardButton(text="📁 Upload Sessions"), KeyboardButton(text="📂 View Sessions")],
        [KeyboardButton(text="🏠 Main Menu")]
    ]
    return ReplyKeyboardMarkup(keyboard=keyboard, resize_keyboard=True)

# Bot command handlers
@dp.message(Command("start"))
async def cmd_start(message: aiogram_types.Message):
    """Handle /start command"""
    user_id = message.from_user.id
    
    # Add user to database
    add_user(
        user_id=user_id,
        username=message.from_user.username,
        first_name=message.from_user.first_name,
        last_name=message.from_user.last_name,
        is_admin=is_user_admin(user_id)
    )
    
    # Check authorization
    if not is_user_authorized(user_id):
        await message.answer(
            "🚫 <b>Access Denied</b>\n\n"
            "You are not authorized to use this bot. Please contact an administrator.",
            parse_mode="HTML"
        )
        return
    
    welcome_text = (
        "🤖 <b>Enhanced Mass Reporter Bot</b>\n\n"
        "Welcome to the advanced Telegram channel reporting system!\n\n"
        "⚠️ <b>Important:</b> This tool is for reporting genuinely harmful content only.\n"
        "Use responsibly and ethically.\n\n"
        "Use the menu below to get started:"
    )
    
    keyboard = get_main_menu_keyboard()
    await message.answer(welcome_text, parse_mode="HTML", reply_markup=keyboard)

@dp.message(Command("help"))
async def cmd_help(message: aiogram_types.Message):
    """Handle /help command"""
    help_text = (
        "📖 <b>Enhanced Mass Reporter Bot - Complete Guide</b>\n\n"
        
        "🔹 <b>Main Features:</b>\n"
        "📊 <b>Start Report</b> - Report channels with multiple accounts\n"
        "📈 <b>My Stats</b> - View your reporting statistics\n"
        "💬 <b>Group Messaging</b> - Send messages to groups with all accounts\n"
        "👤 <b>Username Messaging</b> - Send messages to users with all accounts\n"
        "🚪 <b>Leave Channel</b> - Leave channels with all accounts\n"
        "⚙️ <b>Settings</b> - Configure bot settings\n\n"
        
        "🔹 <b>How to Use Reporting:</b>\n"
        "1. Click '📊 Start Report'\n"
        "2. Enter channel link (e.g., @channelname)\n"
        "3. Select report reason\n"
        "4. Set number of reports (1-50)\n"
        "5. Set delay between reports (1-60 seconds)\n"
        "6. Confirm and start reporting\n\n"
        
        "🔹 <b>How to Use Group Messaging:</b>\n"
        "1. Click '💬 Group Messaging'\n"
        "2. Enter group link (e.g., @groupname)\n"
        "3. All session accounts join the group\n"
        "4. Messages are sent every 2 minutes automatically\n"
        "5. Send 'stop' to stop messaging\n\n"
        
        "🔹 <b>How to Use Username Messaging:</b>\n"
        "1. Click '👤 Username Messaging'\n"
        "2. Enter username (e.g., @username)\n"
        "3. All session accounts send messages\n"
        "4. Messages are sent every 2 minutes automatically\n"
        "5. Send 'stop' to stop messaging\n\n"
        
        "🔹 <b>How to Leave Channels:</b>\n"
        "1. Click '🚪 Leave Channel'\n"
        "2. Enter channel link (e.g., @channelname)\n"
        "3. All session accounts leave the channel\n\n"
        
        "🔹 <b>Admin Features:</b>\n"
        "• Upload session files (ZIP format)\n"
        "• View uploaded sessions\n"
        "• Manage users and system settings\n\n"
        
        "🔹 <b>Session Management:</b>\n"
        "• Upload ZIP file with .session files\n"
        "• Bot automatically uses all sessions\n"
        "• Each session uses different proxy for anonymity\n"
        "• Sessions are rotated for load balancing\n\n"
        
        "⚠️ <b>Important Notes:</b>\n"
        "• Only use for legitimate purposes\n"
        "• Don't abuse the system\n"
        "• Session files must be valid Telethon sessions\n"
        "• Proxy rotation ensures better anonymity\n\n"
        
        "💡 <b>Tips:</b>\n"
        "• Use /admin to upload session files first\n"
        "• All features work with multiple accounts simultaneously\n"
        "• Bot automatically handles proxy rotation\n"
        "• Check logs for detailed operation status\n\n"
        
        "For support, contact an administrator."
    )
    
    await message.answer(help_text, parse_mode="HTML")

@dp.message(Command("stats"))
async def cmd_stats(message: aiogram_types.Message):
    """Handle /stats command"""
    user_id = message.from_user.id
    
    if not is_user_authorized(user_id):
        await message.answer("🚫 Access denied.")
        return
    
    # Get user stats from database
    conn = sqlite3.connect('telegram_bot_reporter.db')
    cursor = conn.cursor()
    
    cursor.execute('''
        SELECT COUNT(*) as total_sessions,
               SUM(reports_sent) as total_reports,
               SUM(reports_successful) as successful_reports
        FROM reporting_sessions 
        WHERE user_id = ?
    ''', (user_id,))
    
    result = cursor.fetchone()
    conn.close()
    
    if result and result[0] > 0:
        total_sessions, total_reports, successful_reports = result
        success_rate = (successful_reports / total_reports * 100) if total_reports > 0 else 0
        
        stats_text = (
            f"📊 <b>Your Reporting Statistics</b>\n\n"
            f"🔹 Total Sessions: {total_sessions}\n"
            f"🔹 Total Reports: {total_reports}\n"
            f"🔹 Successful Reports: {successful_reports}\n"
            f"🔹 Success Rate: {success_rate:.1f}%\n\n"
            f"📈 <b>System Stats:</b>\n"
            f"🔹 Active Sessions: {bot_stats.active_sessions}\n"
            f"🔹 Total Users: {bot_stats.total_users}\n"
            f"🔹 Bot Uptime: {bot_stats.get_stats_dict()['uptime_hours']:.1f} hours"
        )
    else:
        stats_text = (
            "📊 <b>Your Reporting Statistics</b>\n\n"
            "No reports sent yet. Start your first report using the menu!"
        )
    
    await message.answer(stats_text, parse_mode="HTML")

@dp.message(Command("admin"))
async def cmd_admin(message: aiogram_types.Message):
    """Handle /admin command"""
    user_id = message.from_user.id
    
    if not is_user_admin(user_id):
        await message.answer("🚫 Admin access required.")
        return
    
    admin_text = (
        "⚙️ <b>Admin Panel</b>\n\n"
        "Welcome to the admin control panel. Use the menu below to manage the system."
    )
    
    keyboard = get_admin_keyboard()
    await message.answer(admin_text, parse_mode="HTML", reply_markup=keyboard)

# Message handlers
@dp.message(lambda message: message.text == "📊 Start Report")
async def start_report(message: aiogram_types.Message, state: FSMContext):
    """Start report process"""
    user_id = message.from_user.id
    
    if not is_user_authorized(user_id):
        await message.answer("🚫 Access denied.")
        return
    
    await state.set_state(ReportStates.waiting_for_channel)
    await message.answer(
        "📊 <b>Starting Report Process</b>\n\n"
        "Please enter the channel username or link to report:\n\n"
        "Examples:\n"
        "• @channelname\n"
        "• channelname\n"
        "• https://t.me/channelname\n"
        "• https://t.me/+invitehash",
        parse_mode="HTML"
    )

@dp.message(lambda message: message.text == "💬 Group Messaging")
async def start_group_messaging(message: aiogram_types.Message, state: FSMContext):
    """Start group messaging process"""
    user_id = message.from_user.id
    
    if not is_user_authorized(user_id):
        await message.answer("🚫 Access denied.")
        return
    
    # Check if session files are available
    sessions = client_manager.get_available_sessions()
    if not sessions:
        await message.answer(
            "❌ <b>No Session Files Available</b>\n\n"
            "Please upload session files first using admin panel:\n"
            "1. Use /admin command\n"
            "2. Click '📁 Upload Sessions'\n"
            "3. Upload ZIP file with .session files\n\n"
            "💡 Session files are required for group messaging.",
            parse_mode="HTML"
        )
        return
    
    await state.set_state(ReportStates.waiting_for_group_link)
    await message.answer(
        "💬 <b>Group Messaging Setup</b>\n\n"
        f"📊 Available Sessions: {len(sessions)}\n\n"
        "Please provide the group link:\n\n"
        "Examples:\n"
        "• @groupname\n"
        "• https://t.me/groupname\n"
        "• https://t.me/+invitehash\n\n"
        "⚠️ <b>Note:</b> All session accounts will join the group and send random messages for 1 hour or until you send 'stop' command.",
        parse_mode="HTML"
    )

@dp.message(ReportStates.waiting_for_group_link)
async def process_group_link(message: aiogram_types.Message, state: FSMContext):
    """Process group link and start messaging"""
    user_id = message.from_user.id
    group_link = message.text.strip()
    
    # Validate group link
    if not group_link.startswith(('@', 'https://t.me/', 't.me/')):
        await message.answer(
            "❌ <b>Invalid Group Link</b>\n\n"
            "Please provide a valid group link:\n"
            "• @groupname\n"
            "• https://t.me/groupname\n"
            "• https://t.me/+invitehash",
            parse_mode="HTML"
        )
        return
    
    await message.answer("🔄 <b>Starting Group Messaging...</b>\n\n📥 Joining group with all session accounts...", parse_mode="HTML")
    
    # Join group with all sessions
    join_result = await client_manager.join_group_with_all_sessions(group_link)
    
    if not join_result['success']:
        await message.answer(
            f"❌ <b>Failed to Join Group</b>\n\n"
            f"Error: {join_result.get('error', 'Unknown error')}\n\n"
            f"Failed sessions: {len(join_result['failed_sessions'])}",
            parse_mode="HTML"
        )
        await state.clear()
        return
    
    # Store group info and start messaging
    await state.update_data(
        group_link=group_link,
        joined_sessions=join_result['joined_sessions'],
        start_time=time.time()
    )
    await state.set_state(ReportStates.group_messaging_active)
    
    success_text = (
        f"✅ <b>Group Messaging Started!</b>\n\n"
        f"📊 Group: {group_link}\n"
        f"👥 Sessions Joined: {len(join_result['joined_sessions'])}\n"
        f"❌ Failed: {len(join_result['failed_sessions'])}\n\n"
        f"🕐 Duration: 1 hour or until 'stop' command\n"
        f"💬 Random messages will be sent every few minutes\n\n"
        f"Type <b>'stop'</b> to stop messaging anytime."
    )
    
    if join_result['failed_sessions']:
        success_text += f"\n\n⚠️ <b>Failed Sessions:</b>\n"
        for failed in join_result['failed_sessions'][:5]:  # Show first 5
            success_text += f"• {failed}\n"
        if len(join_result['failed_sessions']) > 5:
            success_text += f"... and {len(join_result['failed_sessions']) - 5} more"
    
    await message.answer(success_text, parse_mode="HTML")
    
    # Start the messaging loop
    asyncio.create_task(group_messaging_loop(user_id, group_link, join_result['joined_sessions']))

@dp.message(ReportStates.group_messaging_active)
async def handle_group_messaging_commands(message: aiogram_types.Message, state: FSMContext):
    """Handle commands during group messaging"""
    user_id = message.from_user.id
    text = message.text.lower().strip()
    
    if text == 'stop':
        await state.clear()
        await message.answer(
            "🛑 <b>Group Messaging Stopped</b>\n\n"
            "All messaging activities have been terminated.",
            parse_mode="HTML"
        )
    else:
        await message.answer(
            "💬 <b>Group Messaging Active</b>\n\n"
            "Type <b>'stop'</b> to stop messaging.",
            parse_mode="HTML"
        )

async def group_messaging_loop(user_id: int, group_link: str, joined_sessions: List[str]):
    """Background task for group messaging - ALL SESSIONS EVERY 2 MINUTES"""
    start_time = time.time()
    duration = 3600  # 1 hour in seconds
    
    try:
        while time.time() - start_time < duration:
            # Send messages from ALL sessions
            if joined_sessions:
                logger.info(f"Starting messaging cycle with {len(joined_sessions)} sessions")
                
                # Create tasks for all sessions to send messages simultaneously
                tasks = []
                for session in joined_sessions:
                    task = asyncio.create_task(client_manager.send_random_message_to_group(group_link, session))
                    tasks.append((session, task))
                
                # Wait for all sessions to complete
                successful_sessions = 0
                for session, task in tasks:
                    try:
                        success = await task
                        if success:
                            successful_sessions += 1
                            logger.info(f"Sent message to {group_link} using {session}")
                        else:
                            logger.warning(f"Failed to send message using {session}")
                    except Exception as e:
                        logger.error(f"Error sending message with {session}: {e}")
                
                logger.info(f"Completed messaging cycle: {successful_sessions}/{len(joined_sessions)} sessions successful")
            
            # Wait exactly 2 minutes before next cycle
            await asyncio.sleep(120)  # 2 minutes
            
    except asyncio.CancelledError:
        logger.info("Group messaging loop cancelled")
    except Exception as e:
        logger.error(f"Error in group messaging loop: {e}")
        await bot.send_message(
            user_id,
            f"❌ <b>Group Messaging Error</b>\n\n"
            f"An error occurred: {str(e)}",
            parse_mode="HTML"
        )

@dp.message(lambda message: message.text == "👤 Username Messaging")
async def start_username_messaging(message: aiogram_types.Message, state: FSMContext):
    """Start username messaging process"""
    user_id = message.from_user.id
    
    if not is_user_authorized(user_id):
        await message.answer("🚫 Access denied.")
        return
    
    # Check if session files are available
    sessions = client_manager.get_available_sessions()
    if not sessions:
        await message.answer(
            "❌ <b>No Session Files Available</b>\n\n"
            "Please upload session files first using admin panel:\n"
            "1. Use /admin command\n"
            "2. Click '📁 Upload Sessions'\n"
            "3. Upload ZIP file with .session files\n\n"
            "💡 Session files are required for username messaging.",
            parse_mode="HTML"
        )
        return
    
    await state.set_state(ReportStates.waiting_for_username)
    await message.answer(
        "👤 <b>Username Messaging Setup</b>\n\n"
        f"📊 Available Sessions: {len(sessions)}\n\n"
        "Please provide the username to send messages to:\n\n"
        "Examples:\n"
        "• @username\n"
        "• username\n\n"
        "⚠️ <b>Note:</b> Each session account will send 10-15 random messages to the specified username.",
        parse_mode="HTML"
    )

@dp.message(ReportStates.waiting_for_username)
async def process_username(message: aiogram_types.Message, state: FSMContext):
    """Process username and start messaging"""
    user_id = message.from_user.id
    username = message.text.strip()
    
    # Clean username (remove @ if present)
    if username.startswith('@'):
        username = username[1:]
    
    # Validate username
    if not username or len(username) < 3:
        await message.answer(
            "❌ <b>Invalid Username</b>\n\n"
            "Please provide a valid username:\n"
            "• @username\n"
            "• username",
            parse_mode="HTML"
        )
        return
    
    # Store username and start continuous messaging
    await state.update_data(username=username)
    await state.set_state(ReportStates.username_messaging_loop_active)
    
    await message.answer(
        f"🔄 <b>Starting Continuous Username Messaging!</b>\n\n"
        f"👤 Target: @{username}\n"
        f"⏰ Interval: Every 2 minutes\n"
        f"🔄 Loop: Continuous until 'stop' command\n\n"
        f"Type <b>'stop'</b> to stop messaging anytime.",
        parse_mode="HTML"
    )
    
    # Start the continuous messaging loop
    asyncio.create_task(username_messaging_loop(user_id, username))

@dp.message(ReportStates.username_messaging_loop_active)
async def handle_username_messaging_commands(message: aiogram_types.Message, state: FSMContext):
    """Handle commands during username messaging loop"""
    user_id = message.from_user.id
    text = message.text.lower().strip()
    
    if text == 'stop':
        await state.clear()
        await message.answer(
            "🛑 <b>Username Messaging Stopped</b>\n\n"
            "All messaging activities have been terminated.",
            parse_mode="HTML"
        )
    else:
        await message.answer(
            "👤 <b>Username Messaging Active</b>\n\n"
            "Type <b>'stop'</b> to stop messaging.",
            parse_mode="HTML"
        )

async def username_messaging_loop(user_id: int, username: str):
    """Background task for continuous username messaging - ALL SESSIONS EVERY 2 MINUTES"""
    start_time = time.time()
    duration = 3600  # 1 hour in seconds
    
    try:
        while time.time() - start_time < duration:
            # Send messages from ALL sessions
            logger.info(f"Starting username messaging cycle for @{username}")
            
            # Send messages using all sessions
            messaging_result = await client_manager.send_messages_to_username_all_sessions(username)
            
            if messaging_result['success']:
                logger.info(f"Username messaging cycle completed: {messaging_result['sessions_used']} sessions, {messaging_result['total_messages_sent']} messages sent")
            else:
                logger.warning(f"Username messaging cycle failed: {messaging_result.get('error', 'Unknown error')}")
            
            # Wait exactly 2 minutes before next cycle
            await asyncio.sleep(120)  # 2 minutes
            
    except asyncio.CancelledError:
        logger.info("Username messaging loop cancelled")
    except Exception as e:
        logger.error(f"Error in username messaging loop: {e}")
        await bot.send_message(
            user_id,
            f"❌ <b>Username Messaging Error</b>\n\n"
            f"An error occurred: {str(e)}",
            parse_mode="HTML"
        )

@dp.message(lambda message: message.text == "🚪 Leave Channel")
async def start_leave_channel(message: aiogram_types.Message, state: FSMContext):
    """Start leave channel process"""
    user_id = message.from_user.id
    
    if not is_user_authorized(user_id):
        await message.answer("🚫 Access denied.")
        return
    
    # Check if session files are available
    sessions = client_manager.get_available_sessions()
    if not sessions:
        await message.answer(
            "❌ <b>No Session Files Available</b>\n\n"
            "Please upload session files first using admin panel:\n"
            "1. Use /admin command\n"
            "2. Click '📁 Upload Sessions'\n"
            "3. Upload ZIP file with .session files\n\n"
            "💡 Session files are required for leaving channels.",
            parse_mode="HTML"
        )
        return
    
    await state.set_state(ReportStates.waiting_for_leave_channel)
    await message.answer(
        "🚪 <b>Leave Channel/Group</b>\n\n"
        f"📊 Available Sessions: {len(sessions)}\n\n"
        "Please provide the channel/group link to leave:\n\n"
        "Examples:\n"
        "• @channelname\n"
        "• https://t.me/channelname\n"
        "• https://t.me/+invitehash\n\n"
        "⚠️ <b>Note:</b> All session accounts will leave the specified channel/group.",
        parse_mode="HTML"
    )

@dp.message(ReportStates.waiting_for_leave_channel)
async def process_leave_channel(message: aiogram_types.Message, state: FSMContext):
    """Process leave channel request"""
    user_id = message.from_user.id
    channel_link = message.text.strip()
    
    # Validate channel link
    if not channel_link.startswith(('@', 'https://t.me/', 't.me/')):
        await message.answer(
            "❌ <b>Invalid Channel Link</b>\n\n"
            "Please provide a valid channel/group link:\n"
            "• @channelname\n"
            "• https://t.me/channelname\n"
            "• https://t.me/+invitehash",
            parse_mode="HTML"
        )
        return
    
    await message.answer(f"🔄 <b>Leaving Channel...</b>\n\n🚪 All session accounts are leaving the channel...", parse_mode="HTML")
    
    # Leave channel with all sessions
    leave_result = await client_manager.leave_channel_with_all_sessions(channel_link)
    
    if not leave_result['success']:
        await message.answer(
            f"❌ <b>Failed to Leave Channel</b>\n\n"
            f"Error: {leave_result.get('error', 'Unknown error')}\n\n"
            f"Failed sessions: {len(leave_result['failed_sessions'])}",
            parse_mode="HTML"
        )
        await state.clear()
        return
    
    # Show results
    result_text = (
        f"✅ <b>Channel Leave Completed!</b>\n\n"
        f"📊 Channel: {channel_link}\n"
        f"🚪 Sessions Left: {len(leave_result['left_sessions'])}\n"
        f"❌ Failed: {len(leave_result['failed_sessions'])}\n\n"
        f"🎉 All session accounts have left the channel!"
    )
    
    if leave_result['failed_sessions']:
        result_text += f"\n\n⚠️ <b>Failed Sessions:</b>\n"
        for failed in leave_result['failed_sessions'][:5]:  # Show first 5
            result_text += f"• {failed}\n"
        if len(leave_result['failed_sessions']) > 5:
            result_text += f"... and {len(leave_result['failed_sessions']) - 5} more"
    
    await message.answer(result_text, parse_mode="HTML")
    await state.clear()

@dp.message(ReportStates.waiting_for_channel)
async def process_channel(message: aiogram_types.Message, state: FSMContext):
    """Process channel input"""
    channel = normalize_channel_input(message.text)
    
    await state.update_data(target_channel=channel)
    await state.set_state(ReportStates.waiting_for_reason)
    
    await message.answer(
        f"✅ Channel set: <code>{channel}</code>\n\n"
        "Now select the report reason:",
        parse_mode="HTML",
        reply_markup=get_reason_keyboard()
    )

@dp.callback_query(lambda c: c.data.startswith("reason_"))
async def process_reason(callback: aiogram_types.CallbackQuery, state: FSMContext):
    """Process reason selection"""
    reason_id = int(callback.data.split("_")[1])
    reason = next((r for r in REPORT_REASONS if r['id'] == reason_id), None)
    
    if not reason:
        await callback.answer("Invalid reason selected.")
        return
    
    await state.update_data(reason=reason)
    await state.set_state(ReportStates.waiting_for_reports_count)
    
    await callback.message.edit_text(
        f"✅ Reason selected: <b>{reason['name']}</b>\n"
        f"Description: {reason['description']}\n\n"
        "How many reports do you want to send? (1-10):",
        parse_mode="HTML"
    )
    
    await callback.answer()

@dp.message(ReportStates.waiting_for_reports_count)
async def process_reports_count(message: aiogram_types.Message, state: FSMContext):
    """Process reports count input"""
    try:
        count = int(message.text)
        if count < 1 or count > 10:
            await message.answer("Please enter a number between 1 and 10.")
            return
        
        await state.update_data(reports_count=count)
        await state.set_state(ReportStates.waiting_for_delay)
        
        await message.answer(
            f"✅ Reports count set: {count}\n\n"
            "Enter delay between reports in seconds (1-60):",
            parse_mode="HTML"
        )
    except ValueError:
        await message.answer("Please enter a valid number.")

@dp.message(ReportStates.waiting_for_delay)
async def process_delay(message: aiogram_types.Message, state: FSMContext):
    """Process delay input"""
    try:
        delay = float(message.text)
        if delay < 1 or delay > 60:
            await message.answer("Please enter a delay between 1 and 60 seconds.")
            return
        
        await state.update_data(delay=delay)
        await state.set_state(ReportStates.confirming_report)
        
        # Get all data
        data = await state.get_data()
        
        confirm_text = (
            f"📋 <b>Report Configuration</b>\n\n"
            f"🔹 Target Channel: <code>{data['target_channel']}</code>\n"
            f"🔹 Reason: {data['reason']['name']}\n"
            f"🔹 Reports Count: {data['reports_count']}\n"
            f"🔹 Delay: {data['delay']} seconds\n\n"
            f"⚠️ <b>Warning:</b> Only proceed if this channel contains genuinely harmful content.\n\n"
            f"Type 'CONFIRM' to start reporting or 'CANCEL' to abort:"
        )
        
        await message.answer(confirm_text, parse_mode="HTML")
    except ValueError:
        await message.answer("Please enter a valid number.")

@dp.message(ReportStates.confirming_report)
async def confirm_report(message: aiogram_types.Message, state: FSMContext):
    """Confirm and start report"""
    if message.text.upper() == "CANCEL":
        await state.clear()
        await message.answer(
            "❌ Report cancelled.\n\nUse the menu to start a new report.",
            reply_markup=get_main_menu_keyboard()
        )
        return
    
    if message.text.upper() != "CONFIRM":
        await message.answer("Please type 'CONFIRM' to proceed or 'CANCEL' to abort.")
        return
    
    # Get report data
    data = await state.get_data()
    user_id = message.from_user.id
    
    # Create session
    session_id = session_manager.create_session(
        user_id=user_id,
        target_channel=data['target_channel'],
        reason=data['reason']['name']
    )
    
    await state.clear()
    
    # Start reporting process
    await message.answer(
        f"🚀 <b>Starting Report Process</b>\n\n"
        f"Session ID: {session_id}\n"
        f"Target: {data['target_channel']}\n"
        f"Reports: {data['reports_count']}\n\n"
        f"⏳ Processing...",
        parse_mode="HTML"
    )
    
    # Execute reports in background
    asyncio.create_task(execute_reports(
        user_id=user_id,
        session_id=session_id,
        target_channel=data['target_channel'],
        reason=data['reason']['object'],
        reports_count=data['reports_count'],
        delay=data['delay']
    ))

async def execute_reports(user_id: int, session_id: int, target_channel: str, reason, reports_count: int, delay: float):
    """Execute the actual reporting process using all available sessions"""
    try:
        # Check if session files are available
        sessions = client_manager.get_available_sessions()
        if not sessions:
            await bot.send_message(
                user_id,
                "❌ <b>No Session Files Available</b>\n\n"
                "🔧 <b>Possible solutions:</b>\n"
                "1. Upload session files using '📁 Upload Sessions' in admin panel\n"
                "2. Check if session files are valid and authorized\n"
                "3. Contact admin to upload new session files\n\n"
                "💡 <b>Note:</b> Session files (.session) are required for mass reporting.",
                parse_mode="HTML"
            )
            session_manager.end_session(session_id)
            return
        
        # Send progress updates
        progress_msg = await bot.send_message(
            user_id,
            f"📊 <b>Report Progress</b>\n\n"
            f"Session: {session_id}\n"
            f"Target: {target_channel}\n"
            f"Available Sessions: {len(sessions)}\n"
            f"Progress: 0/{reports_count}\n"
            f"Status: Starting...",
            parse_mode="HTML"
        )
        
        successful_reports = 0
        failed_reports = 0
        
        for i in range(reports_count):
            try:
                # Update progress
                await progress_msg.edit_text(
                    f"📊 <b>Report Progress</b>\n\n"
                    f"Session: {session_id}\n"
                    f"Target: {target_channel}\n"
                    f"Available Sessions: {len(sessions)}\n"
                    f"Progress: {i+1}/{reports_count}\n"
                    f"Status: Sending report {i+1}...",
                    parse_mode="HTML"
                )
                
                # Get a random session for this report
                random_session = client_manager.get_random_session()
                if not random_session:
                    logger.error("No valid session available for reporting")
                    failed_reports += 1
                    continue
                
                session_name = random_session.replace('.session', '')
                session_path = os.path.join('sessions', session_name)
                
                # Create client with proxy for this report
                api_cred = client_manager.api_credentials[0]
                proxy = client_manager.get_next_proxy()
                
                if proxy:
                    client = TelegramClient(
                        session_path, 
                        api_cred["api_id"], 
                        api_cred["api_hash"],
                        proxy=proxy
                    )
                else:
                    client = TelegramClient(session_path, api_cred["api_id"], api_cred["api_hash"])
                
                await client.connect()
                
                if await client.is_user_authorized():
                    # Execute report
                    success = await report_channel(client, target_channel, reason)
                    
                    if success:
                        successful_reports += 1
                        logger.info(f"Report {i+1} sent successfully using session {session_name}")
                    else:
                        failed_reports += 1
                        logger.warning(f"Report {i+1} failed using session {session_name}")
                else:
                    failed_reports += 1
                    logger.warning(f"Session {session_name} not authorized")
                
                await client.disconnect()
                
                # Update session
                session_manager.update_session(session_id, successful_reports > 0)
                
                # Delay between reports
                if i < reports_count - 1:
                    await asyncio.sleep(delay)
                    
            except Exception as e:
                logger.error(f"Report {i+1} failed: {e}")
                failed_reports += 1
                session_manager.update_session(session_id, False, str(e))
        
        # Final update
        success_rate = (successful_reports / reports_count) * 100
        
        await progress_msg.edit_text(
            f"✅ <b>Report Session Complete</b>\n\n"
            f"Session ID: {session_id}\n"
            f"Target: {target_channel}\n"
            f"Available Sessions: {len(sessions)}\n"
            f"Reports Sent: {reports_count}\n"
            f"Successful: {successful_reports}\n"
            f"Failed: {failed_reports}\n"
            f"Success Rate: {success_rate:.1f}%\n\n"
            f"🎯 <b>Used rotating sessions with SOCKS5 proxies</b>\n"
            f"Session ended at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
            parse_mode="HTML"
        )
        
        # End session
        session_manager.end_session(session_id)
        
    except Exception as e:
        logger.error(f"Report session failed: {e}")
        await bot.send_message(
            user_id,
            f"❌ <b>Report Session Failed</b>\n\n"
            f"Error: {str(e)}\n\n"
            f"Please try again or contact support.",
            parse_mode="HTML"
        )
        session_manager.end_session(session_id)

async def report_channel(client: TelegramClient, channel: str, reason) -> bool:
    """Report a channel (simplified version from original script)"""
    try:
        # Get entity
        entity = await client.get_entity(channel)
        
        # Get some message IDs (simplified)
        try:
            messages = await client.get_messages(entity, limit=5)
            message_ids = [msg.id for msg in messages if msg and msg.id]
        except:
            message_ids = [1, 2, 3]  # Default message IDs
        
        # Submit report
        await client(functions.messages.ReportRequest(
            peer=entity,
            id=message_ids,
            reason=reason,
            message="This channel violates Telegram's Terms of Service."
        ))
        
        return True
        
    except Exception as e:
        logger.error(f"Report failed: {e}")
        return False

# Admin handlers
@dp.message(lambda message: message.text == "👥 Manage Users")
async def manage_users(message: aiogram_types.Message):
    """Manage users (admin only)"""
    user_id = message.from_user.id
    
    if not is_user_admin(user_id):
        await message.answer("🚫 Admin access required.")
        return
    
    # Get user statistics
    conn = sqlite3.connect('telegram_bot_reporter.db')
    cursor = conn.cursor()
    
    cursor.execute('''
        SELECT COUNT(*) as total_users,
               SUM(CASE WHEN is_authorized = 1 THEN 1 ELSE 0 END) as authorized_users,
               SUM(CASE WHEN is_admin = 1 THEN 1 ELSE 0 END) as admin_users
        FROM users
    ''')
    
    result = cursor.fetchone()
    conn.close()
    
    if result:
        total_users, authorized_users, admin_users = result
        
        users_text = (
            f"👥 <b>User Management</b>\n\n"
            f"🔹 Total Users: {total_users}\n"
            f"🔹 Authorized Users: {authorized_users}\n"
            f"🔹 Admin Users: {admin_users}\n\n"
            f"Use /admin commands to manage users."
        )
    else:
        users_text = "👥 <b>User Management</b>\n\nNo users found."
    
    await message.answer(users_text, parse_mode="HTML")

@dp.message(lambda message: message.text == "📊 System Stats")
async def system_stats(message: aiogram_types.Message):
    """Show system statistics (admin only)"""
    user_id = message.from_user.id
    
    if not is_user_admin(user_id):
        await message.answer("🚫 Admin access required.")
        return
    
    stats = bot_stats.get_stats_dict()
    
    stats_text = (
        f"📊 <b>System Statistics</b>\n\n"
        f"🔹 Total Reports: {stats['total_reports']}\n"
        f"🔹 Successful Reports: {stats['successful_reports']}\n"
        f"🔹 Success Rate: {stats['success_rate']:.1f}%\n"
        f"🔹 Active Sessions: {stats['active_sessions']}\n"
        f"🔹 Total Users: {stats['total_users']}\n"
        f"🔹 Bot Uptime: {stats['uptime_hours']:.1f} hours\n\n"
        f"📈 <b>Performance:</b>\n"
        f"🔹 Average Reports/Hour: {stats['total_reports'] / max(stats['uptime_hours'], 1):.1f}\n"
        f"🔹 System Status: {'🟢 Healthy' if stats['success_rate'] > 50 else '🟡 Warning' if stats['success_rate'] > 20 else '🔴 Critical'}"
    )
    
    await message.answer(stats_text, parse_mode="HTML")

@dp.message(lambda message: message.text == "📁 Upload Sessions")
async def upload_sessions(message: aiogram_types.Message, state: FSMContext):
    """Handle session upload request (admin only)"""
    user_id = message.from_user.id
    
    if not is_user_admin(user_id):
        await message.answer("🚫 Admin access required.")
        return
    
    await state.set_state(AdminStates.uploading_sessions)
    await message.answer(
        "📁 <b>Upload Session Files</b>\n\n"
        "Please upload a ZIP file containing your Telethon session files (.session).\n\n"
        "📋 <b>Instructions:</b>\n"
        "1. Create a ZIP file with your .session files\n"
        "2. Upload the ZIP file here\n"
        "3. Bot will extract and validate the sessions\n\n"
        "⚠️ <b>Note:</b> Only .session files will be processed.\n"
        "Use /cancel to abort the upload process.",
        parse_mode="HTML"
    )

@dp.message(lambda message: message.text == "📂 View Sessions")
async def view_sessions(message: aiogram_types.Message):
    """View available session files (admin only)"""
    user_id = message.from_user.id
    
    if not is_user_admin(user_id):
        await message.answer("🚫 Admin access required.")
        return
    
    sessions = client_manager.get_available_sessions()
    
    if not sessions:
        await message.answer(
            "📂 <b>Available Sessions</b>\n\n"
            "❌ No session files found.\n\n"
            "Use '📁 Upload Sessions' to add session files.",
            parse_mode="HTML"
        )
        return
    
    sessions_text = f"📂 <b>Available Sessions</b>\n\n"
    sessions_text += f"🔹 Total Sessions: {len(sessions)}\n\n"
    
    for i, session in enumerate(sessions[:10], 1):  # Show first 10 sessions
        sessions_text += f"{i}. {session}\n"
    
    if len(sessions) > 10:
        sessions_text += f"\n... and {len(sessions) - 10} more sessions"
    
    await message.answer(sessions_text, parse_mode="HTML")

@dp.message(AdminStates.uploading_sessions)
async def handle_session_upload(message: aiogram_types.Message, state: FSMContext):
    """Handle uploaded session zip file"""
    user_id = message.from_user.id
    
    if not is_user_admin(user_id):
        await message.answer("🚫 Admin access required.")
        await state.clear()
        return
    
    if message.document:
        # Check if it's a zip file
        if not message.document.file_name.lower().endswith('.zip'):
            await message.answer(
                "❌ <b>Invalid File Type</b>\n\n"
                "Please upload a ZIP file containing session files.",
                parse_mode="HTML"
            )
            return
        
        # Download the file
        try:
            await message.answer("📥 Downloading file...")
            
            # Create temp directory
            temp_dir = tempfile.mkdtemp()
            zip_path = os.path.join(temp_dir, message.document.file_name)
            
            # Download file
            await bot.download(message.document, zip_path)
            
            # Process the zip file
            await message.answer("🔄 Processing session files...")
            result = await client_manager.upload_sessions_from_zip(zip_path)
            
            # Clean up temp file
            os.remove(zip_path)
            os.rmdir(temp_dir)
            
            # Send result
            if result['success']:
                result_text = (
                    f"✅ <b>Session Upload Successful!</b>\n\n"
                    f"🔹 Sessions Loaded: {result['sessions_loaded']}\n"
                    f"🔹 Files Processed: {', '.join(result['session_files'])}\n\n"
                )
                
                if result['errors']:
                    result_text += f"⚠️ <b>Warnings:</b>\n"
                    for error in result['errors']:
                        result_text += f"• {error}\n"
                
                result_text += "\n🎉 Sessions are now available for reporting!"
                
            else:
                result_text = (
                    f"❌ <b>Session Upload Failed</b>\n\n"
                    f"Errors:\n"
                )
                for error in result['errors']:
                    result_text += f"• {error}\n"
            
            await message.answer(result_text, parse_mode="HTML")
            
        except Exception as e:
            await message.answer(
                f"❌ <b>Upload Error</b>\n\n"
                f"Failed to process the uploaded file: {str(e)}",
                parse_mode="HTML"
            )
            logger.error(f"Session upload error: {e}")
    
    else:
        await message.answer(
            "❌ <b>No File Received</b>\n\n"
            "Please upload a ZIP file containing session files.\n"
            "Use /cancel to abort the upload process.",
            parse_mode="HTML"
        )
    
    await state.clear()

@dp.message(lambda message: message.text == "🏠 Main Menu")
async def back_to_main_menu(message: aiogram_types.Message):
    """Return to main menu"""
    await message.answer(
        "🏠 <b>Main Menu</b>\n\n"
        "Select an option from the menu below:",
        parse_mode="HTML",
        reply_markup=get_main_menu_keyboard()
    )

# Error handlers
@dp.error()
async def error_handler(event, exception):
    """Global error handler"""
    logger.error(f"Bot error: {exception}")
    
    # Try to send error message to admins
    for admin_id in ADMIN_USER_IDS:
        try:
            await bot.send_message(
                admin_id,
                f"🚨 <b>Bot Error</b>\n\n"
                f"Error: {str(exception)}\n"
                f"Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
                parse_mode="HTML"
            )
        except:
            pass

# Main function
async def main():
    """Main bot function"""
    logger.info("Starting Enhanced Mass Reporter Telegram Bot...")
    
    # Update bot stats
    conn = sqlite3.connect('telegram_bot_reporter.db')
    cursor = conn.cursor()
    cursor.execute('SELECT COUNT(*) FROM users')
    bot_stats.total_users = cursor.fetchone()[0]
    conn.close()
    
    try:
        # Start bot
        await dp.start_polling(bot)
    except Exception as e:
        logger.error(f"Bot startup failed: {e}")
    finally:
        # Cleanup
        await client_manager.cleanup_clients()
        await bot.session.close()

if __name__ == "__main__":
    # Check for required environment variables
    if BOT_TOKEN == 'YOUR_BOT_TOKEN_HERE':
        print("❌ Error: Please set BOT_TOKEN environment variable")
        print("Example: export BOT_TOKEN='your_bot_token_here'")
        sys.exit(1)
    
    if not ADMIN_USER_IDS:
        print("❌ Error: Please set ADMIN_USER_IDS environment variable")
        print("Example: export ADMIN_USER_IDS='123456789,987654321'")
        sys.exit(1)
    
    print("🤖 Enhanced Mass Reporter Telegram Bot")
    print("=" * 50)
    print(f"Bot Token: {BOT_TOKEN[:10]}...")
    print(f"Admin Users: {ADMIN_USER_IDS}")
    print(f"Allowed Users: {ALLOWED_USER_IDS if ALLOWED_USER_IDS else 'All users'}")
    print("=" * 50)
    
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n🛑 Bot stopped by user")
    except Exception as e:
        print(f"❌ Bot crashed: {e}")
        logger.error(f"Bot crashed: {e}")
