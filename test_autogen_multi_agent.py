#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
AutoGen多智能体协作系统
利用AutoGen的智能体对话协议实现Text2SQL的自动协作
简化后的多智能体不再使用customer_agent，仅保留text2sql_agent
添加apriori_agent，用于处理用户先验知识
"""

import os
import sys
import asyncio
import logging
import hashlib
from datetime import datetime
from typing import Dict, Any, List, Optional, Set
from dotenv import load_dotenv
from sqlalchemy import false
from autogen import ConversableAgent
from autogen import Agent, AssistantAgent, UserProxyAgent, GroupChat, GroupChatManager

# 添加项目根目录到Python路径
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# 加载环境变量
load_dotenv()

# 导入提示词管理器
from prompt.prompts_manager import prompts_manager

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def get_database_schema(table_name: str = None) -> str:
    """获取数据库表结构信息 - 全局函数版本"""
    try:
        # 导入数据库管理器
        from utils.database import db_manager
        
        # 首先获取数据库中所有表名
        all_tables = db_manager.get_all_tables()
        
        if table_name:
            # 检查表是否存在
            if table_name not in all_tables:
                # 如果表不存在，返回所有可用表名供参考
                available_tables = "，".join(all_tables[:10])
                return f"未找到表 '{table_name}'。数据库中可用表包括：{available_tables}"
            
            # 获取特定表的结构
            table_schema = db_manager.get_table_schema(table_name)
            if table_schema:
                schema_info = f"表 {table_name} 结构：\n"
                for column in table_schema:
                    schema_info += f"- {column['column_name']} ({column['data_type']})"
                    if column['column_key'] == 'PRI':
                        schema_info += " [主键]"
                    if column['is_nullable'] == 'NO':
                        schema_info += " [非空]"
                    if column['column_comment']:
                        schema_info += f" - {column['column_comment']}"
                    schema_info += "\n"
                return schema_info
            else:
                return f"表 {table_name} 结构为空"
        else:
            # 获取所有表的结构概览
            if all_tables:
                schema_info = "数据库表结构概览：\n"
                schema_info += f"总表数：{len(all_tables)}\n\n"
                
                # 查找包含风险相关字段的表
                risk_tables = []
                for table in all_tables[:15]:  # 限制检查前15个表
                    try:
                        table_schema = db_manager.get_table_schema(table)
                        # 检查是否包含风险相关字段
                        risk_fields = [col for col in table_schema if 
                                     'risk' in col['column_name'].lower() or 
                                     'overdue' in col['column_name'].lower() or
                                     'level' in col['column_name'].lower()]
                        if risk_fields:
                            risk_tables.append((table, risk_fields))
                    except:
                        continue
                
                if risk_tables:
                    schema_info += "包含风险相关字段的表：\n"
                    for table, fields in risk_tables:
                        schema_info += f"\n表 {table}：\n"
                        for field in fields:
                            schema_info += f"  - {field['column_name']} ({field['data_type']})\n"
                
                # 显示所有表的结构概览
                schema_info += "\n所有表结构概览：\n"
                for table in all_tables[:15]:  # 限制显示前10个表
                    table_schema = db_manager.get_table_schema(table)
                    schema_info += f"\n表 {table} 结构：\n"
                    for column in table_schema[:10]:  # 每个表显示前5个字段
                        schema_info += f"  - {column['column_name']} ({column['data_type']})"
                        if column['column_key'] == 'PRI':
                            schema_info += " [主键]"
                        schema_info += "\n"
                    if len(table_schema) > 5:
                        schema_info += f"  ... 还有 {len(table_schema) - 5} 个字段\n"
                
                if len(all_tables) > 10:
                    schema_info += f"\n... 还有 {len(all_tables) - 10} 个表未显示"
                
                return schema_info
            else:
                return "数据库中没有表"
    except Exception as e:
        logger.error(f"获取数据库结构出错: {e}")
        return f"获取数据库结构异常: {str(e)}"


class QueryClassifier:
    """查询分类器，负责识别查询类型"""
    
    @staticmethod
    def classify_query(query: str) -> str:
        """分类查询类型
        
        Args:
            query: 用户查询文本
            
        Returns:
            查询类型：text2sql 或 segmentation
        """
        # Text2SQL查询关键词
        text2sql_keywords = [
            "查询", "统计", "获取", "计算", "有哪些", "有多少", 
            "显示", "列出", "找出", "哪些", "多少", "求和", 
            "平均值", "最大值", "最小值", "排序", "筛选"
        ]
        
        # 客户细分查询关键词
        segmentation_keywords = [
            "客户细分", "客户对比", "分析客群", "目标客群", "高价值客户",
            "普通客户", "客户特征", "年龄段客户", "对比不同", "年龄段",
            "客群特征", "客户行为", "存款行为"
        ]
        
        # 特殊处理：如果包含"对比"和"年龄/年龄段"，优先识别为segmentation
        if "对比" in query and any(age_word in query for age_word in ["年龄", "年龄段"]):
            return "segmentation"
        
        # 检查是否包含细分关键词
        for keyword in segmentation_keywords:
            if keyword in query:
                return "segmentation"
        
        # 检查是否包含SQL查询关键词
        for keyword in text2sql_keywords:
            if keyword in query:
                return "text2sql"
        
        # 默认返回text2sql  
        return "text2sql"
class Apriori_Agent(AssistantAgent):
    """Text2SQL功能智能体，集成现有的Text2SQL处理器"""
    
    def __init__(self, name="apriori_agent", llm_config=None):
        """初始化Apriori_Agent
        
        Args:
            name: 智能体名称
            llm_config: LLM配置参数
        """
        default_llm_config = llm_config or {
            "model": "qwen-plus",
            "temperature": 0.1,
            "max_tokens": 5000,
            "timeout": 120,
            "api_key": os.getenv("OPENAI_API_KEY"),
            "base_url": os.getenv("OPENAI_BASE_URL", "https://dashscope.aliyuncs.com/compatible-mode/v1")
        }
        
        system_message = """你是一个专业的先验知识智能体，擅长根据用户先验知识回答问题。
        你的主要职责是：
        1. 理解用户的先验知识查询
        2. 调用先验知识工具获取数据
        3. 当查询不明确时，向用户提问以获取更多信息
        4. 总结查询结果并提供自然语言解释
        如果你收到客户细分相关的查询，请将其转交给客户细分智能体处理。
        """
        
        super().__init__(name=name, system_message=system_message, llm_config=default_llm_config)
        
        # 初始化Text2SQL处理器
        try:
            from text2sql_module.huaxiang_Apriori import My_Apriori_ProcessorLangGraph
            self.apriori_processor = My_Apriori_ProcessorLangGraph()
            logger.info("My_Apriori_ProcessorLangGraph初始化成功")
        except Exception as e:
            logger.error(f"初始化Apriori处理器失败: {e}")
            self.apriori_processor = None


class Text2SQLFunctionAgent(AssistantAgent):
    """Text2SQL功能智能体，集成现有的Text2SQL处理器"""
    
    def __init__(self, name="text2sql_agent", llm_config=None):
        """初始化Text2SQLFunctionAgent
        
        Args:
            name: 智能体名称
            llm_config: LLM配置参数
        """
        default_llm_config = llm_config or {
            "model": "qwen-plus",
            "temperature": 0.1,
            "max_tokens": 5000,
            "timeout": 120,
            "api_key": os.getenv("OPENAI_API_KEY"),
            "base_url": os.getenv("OPENAI_BASE_URL", "https://dashscope.aliyuncs.com/compatible-mode/v1")
        }
        
        system_message = """你是一个专业的Text2SQL数据查询智能体，擅长将自然语言转换为SQL查询。
        你的主要职责是：
        1. 理解用户的自然语言查询
        2. 调用SQL查询工具获取数据
        3. 当查询不明确时，向用户提问以获取更多信息
        4. 总结查询结果并提供自然语言解释
        如果你收到客户细分相关的查询，请将其转交给客户细分智能体处理。
        """
        
        super().__init__(name=name, system_message=system_message, llm_config=default_llm_config)
        
        # 初始化Text2SQL处理器
        try:
            from text2sql_module.text2sql_processor_langgraph import Text2SQLProcessorLangGraph
            self.text2sql_processor = Text2SQLProcessorLangGraph()
            logger.info("Text2SQLProcessorLangGraph初始化成功")
        except Exception as e:
            logger.error(f"初始化Text2SQL处理器失败: {e}")
            self.text2sql_processor = None


class IntegratedMultiAgentSystem:
    """基于AutoGen的集成多智能体系统，实现智能体自动协作"""
    
    def __init__(self):
        """初始化集成系统"""
        self.session_id = f"session_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        self.conversation_history: List[Dict[str, Any]] = []
        self.query_classifier = QueryClassifier()
        
        
        # 初始化LLM客户端
        from utils.llm_client import initialize_llm_client
        self.llm_client = initialize_llm_client()
        
        # 初始化AutoGen智能体系统
        self._init_autogen_agents()
        
        logger.info(f"集成多智能体系统初始化完成，会话ID: {self.session_id}")
    
        
    def generate_final_report(self) -> str:
        """生成最终的 Markdown 格式分析报告"""
        try:
            # 收集所有查询结果
            query_results, user_query = [], ""
            for msg in self.group_chat.messages:
                content = msg.get("content", "")
                # 只保留 SQL 成功结果
                if 'SQL查询执行完成:' in content or '查询意图:' in content:
                    
                    query_results.append(content)
                    logger.info(f"添加生成报告查询结果: {content}")
                # 记录第一条用户查询
                elif msg.get("role") == "user" and not user_query:
                    user_query = content

            if not query_results:
                return "没有找到可用的查询结果，请先执行查询获取数据。"
            if self.llm_client is None:
                return "大语言模型客户端未初始化，无法生成报告。"

            report_prompt = f"""用户查询: {user_query}

    查询结果:
    {chr(10).join(query_results)}

    请严格按照以下 Markdown 模板生成分析总结报告：

    # 分析总结报告

    ## 1. 查询数据总结分析
    - **核心指标概览**：列出查询结果中的关键数据指标（如平均值、总数、占比等）
    - **数据分布**：描述数据的分布特征（如集中趋势、离散程度等）
    - **关键观察点**：指出数据中的显著特征或异常值

    ## 2. 数据深度分析
    - **客户群体特征**：分析符合条件的客户的特征
    - **数据分布情况**：分析数据的分布情况
    - **购买行为分析**：分析客户的购买行为特征

    ## 3. 总结与建议
    ### 主要发现
    1.
    2.
    3.

    ### 业务价值
    -
    -

    ### 行动建议
    1.
    2.
    3.

    在报告末尾必须添加 "<END>" 标记表示任务完成。"""
            messages = [
                {
                    "role": "system",
                    "content": "你是数据分析报告专家，擅长将 SQL 结果转化为结构化的 Markdown 报告。"
                },
                {"role": "user", "content": report_prompt}
            ]

            response = self.llm_client.chat_completion(messages, temperature=0.3, max_tokens=5000)
            return response["content"] if response["success"] else f"生成报告出错: {response.get('error', '未知错误')}"
        except Exception as e:
            logger.error(f"生成最终报告时发生异常: {e}")
            return f"生成报告时发生错误: {str(e)}"
           
#     def generate_final_report(self) -> str:
#         """生成最终的Markdown格式分析报告"""
#         try:
#             print("=" * 80)
#             print("完整消息结构分析:")
#             print("=" * 80)
#             # 检查所有可能的消息容器
#             print(f"self.group_chat.messages 数量: {len(self.group_chat.messages)}")
#             print(f"self.group_chat_manager.chat_history 数量: {len(getattr(self.group_chat_manager, 'chat_history', []))}")
#             print(f"self.group_chat_manager._oai_messages 数量: {len(getattr(self.group_chat_manager, '_oai_messages', []))}")
#             # 详细分析每个消息容器
#             for msg_container_name, msg_container in [
#                 ('group_chat.messages', self.group_chat.messages),
#                 ('chat_history', getattr(self.group_chat_manager, 'chat_history', [])),
#                 ('_oai_messages', getattr(self.group_chat_manager, '_oai_messages', []))
#             ]:
#                 print(f"\n--- {msg_container_name} 详细内容 ---")
#                 for i, msg in enumerate(msg_container):
#                     print(f"消息 {i}:")
#                     print(f"  类型: {type(msg)}")
#                     if hasattr(msg, '__dict__'):
#                         print(f"  属性: {list(msg.__dict__.keys())}")
#                     print(f"  内容: {str(msg)[:200]}...")
#                     print("-" * 40)
#             # 尝试从多个源收集查询结果
#             query_results = []
#             user_query = ""
#             # 方案1: 从 group_chat.messages 收集
#             for message in self.group_chat.messages:
#                 if isinstance(message, dict):
#                     content = message.get('content', '')
#                     name = message.get('name', '')  # pyright: ignore[reportUnusedVariable, reportUnusedVariable]
#                     role = message.get('role', '')
#                 else:
#                     # 如果不是字典，尝试获取属性
#                     content = getattr(message, 'content', str(message))
#                     name = getattr(message, 'name', 'unknown')  # pyright: ignore[reportUnusedVariable]
#                     role = getattr(message, 'role', 'unknown')
#                 if 'SQL查询执行完成:' in content or '查询意图:' in content:
#                     query_results.append(content)
#                     print(f"[FOUND] 在 group_chat.messages 中找到查询结果!")
#                 if role == 'user' and not user_query:
#                     user_query = content
#             # 方案2: 如果没找到，从 chat_history 收集
#             if not query_results and hasattr(self.group_chat_manager, 'chat_history'):
#                 for message in self.group_chat_manager.chat_history:
#                     content = message.get('content', '')
#                     if 'SQL查询执行完成:' in content or '查询意图:' in content:
#                         query_results.append(content)
#                         print(f"[FOUND] 在 chat_history 中找到查询结果!")
#             # 方案3: 如果还没找到，从 _oai_messages 收集
#             if not query_results and hasattr(self.group_chat_manager, '_oai_messages'):
#                 for message in self.group_chat_manager._oai_messages:
#                     content = message.get('content', '')
#                     if 'SQL查询执行完成:' in content or '查询意图:' in content:
#                         query_results.append(content)
#                         print(f"[FOUND] 在 _oai_messages 中找到查询结果!")
                    
#             print(f"\n最终结果: 找到 {len(query_results)} 个查询结果")
#             if not query_results:
#                 return """没有找到可用的查询结果。
# 调试信息:
# - 已检查的消息容器: group_chat.messages, chat_history, _oai_messages
# - 可能的原因: 查询结果存储在不同的消息容器中，或者消息格式与预期不符
# 建议: 请检查上述完整消息结构，确定查询结果的实际存储位置。"""
#             # 如果找到了结果，继续生成报告
#             # ... 原有的报告生成逻辑
#         except Exception as e:
#             return f"生成报告时发生错误: {str(e)}"
    def _init_autogen_agents(self):
        """初始化AutoGen智能体系统"""
        # 初始化LLM配置 - 配置正确的API基础URL以支持Qwen模型
        llm_config = {
            "model": "qwen-plus",
            "temperature": 0.1,
            "max_tokens": 5000,
            "timeout": 120,
            "api_key": os.getenv("OPENAI_API_KEY"),
            "base_url": os.getenv("OPENAI_BASE_URL", "https://dashscope.aliyuncs.com/compatible-mode/v1")
        }
        
        # 获取系统提示消息
        text2sql_system_message = prompts_manager._create_text2sql_system_message()
        apriori_system_message = prompts_manager._create_apriori_system_message()
        
        # 定义函数配置
        function_config = {
            "execute_sql_query": {
                "name": "execute_sql_query",
                "description": "执行SQL查询并返回结果",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "question": {
                            "type": "string",
                            "description": "要执行的SQL查询问题"
                        }
                    },
                    "required": ["question"]
                }
            },
            "get_database_schema": {
                "name": "get_database_schema",
                "description": "获取数据库表结构信息",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "table_name": {
                            "type": "string",
                            "description": "表名（可选），不提供则返回所有表结构"
                        }
                    },
                    "required": []
                }
            },
            "execute_apriori_query": {
                "name": "execute_apriori_query",
                "description": "执行Apriori算法挖掘多标签共现规则",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "question": {
                            "type": "string",
                            "description": "需要使用Apriori算法分析的问题"
                        }
                    },
                    "required": ["question"]
                }
            },
            "analyze_customer_profile": {
                "name": "analyze_customer_profile",
                "description": "根据问题和数据进行客户画像分析",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "question": {
                            "type": "string",
                            "description": "用户提出的问题"
                        },
                        "data": {
                            "type": "string",
                            "description": "获取到的客户数据"
                        },
                        "session_id": {
                            "type": "string",
                            "description": "会话ID"
                        }
                    },
                    "required": ["question", "data", "session_id"]
                }
            },
            "generate_control_group_query": {
                "name": "generate_control_group_query",
                "description": "根据目标组查询问题生成对照组查询问题",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "target_query": {
                            "type": "string",
                            "description": "目标组查询问题"
                        }
                    },
                    "required": ["target_query"]
                }
            },
            "generate_final_report": {
                "name": "generate_final_report",
                "description": "生成最终的Markdown格式分析总结报告",
                "parameters": {
                    "type": "object",
                    "properties": {},
                    "required": []
                }
            }
        }
        
        # 创建Text2SQL智能体
        self.text2sql_agent = AssistantAgent(
            name="text2sql_agent",
            system_message=text2sql_system_message,
            llm_config={
                **llm_config,
                "functions": [function_config["execute_sql_query"], function_config["get_database_schema"]]
            },
            max_consecutive_auto_reply=20
        )
        
        # 初始化Text2SQL处理器
        from text2sql_module.text2sql_processor_langgraph import Text2SQLProcessorLangGraph
        self.text2sql_agent.text2sql_processor = Text2SQLProcessorLangGraph()
        
        # 创建先验知识智能体
        self.apriori_agent = AssistantAgent(
            name="apriori_agent",
            system_message=apriori_system_message,
            llm_config={
                **llm_config,
                "functions": [function_config["execute_apriori_query"]]
            },
            max_consecutive_auto_reply=20
        )
        
        # 初始化Apriori处理器
        from text2sql_module.huaxiang_Apriori import My_Apriori_ProcessorLangGraph
        try:
            self.apriori_agent.apriori_processor = My_Apriori_ProcessorLangGraph()
        except Exception as e:
            logger.error(f"Apriori处理器初始化失败: {str(e)}")
            self.apriori_agent.apriori_processor = None
        
        # 创建决策与调度智能体
        self.decision_agent = AssistantAgent(
            name="decision_agent",
            llm_config={
                **llm_config,
                "functions": [
                    function_config["get_database_schema"],
                    function_config["generate_final_report"]
                ]
            },
            system_message=prompts_manager.prompts['group_chat']['decision_agent_prompt']
        )
        
        # 设置工具映射，实现无缝集成
        self._setup_function_map()
        
        # 创建智能体群组和管理器
        self._create_group_chat()
    
    def _setup_function_map(self):
        """设置函数映射，集成现有工具"""
        # 定义可用的工具函数
        def execute_sql_query(question: str) -> str:
            """执行SQL查询"""
            try:
                # 检查text2sql_processor是否可用
                if hasattr(self.text2sql_agent, 'text2sql_processor') and self.text2sql_agent.text2sql_processor:
                    # 使用text2sql_processor处理自然语言查询
                    result = self.text2sql_agent.text2sql_processor.process_query(
                        question=question,
                        session_id=self.session_id,
                        entities=None,
                        conversation_history=self.conversation_history
                    )
                    
                    # 转换为AutoGen兼容的字符串格式
                    if result.get('success', False):
                        explanation = result.get('explanation', '查询执行成功')
                        sql_query = result.get('sql_query', '')
                        # 从execution_result中获取实际的查询结果数据
                        execution_result = result.get('execution_result', {})
                        query_result = execution_result.get('data', [])
                        
                        # 检查是否有修正历史（这表明之前有执行错误但已修正）
                        if 'corrected_sql' in result:
                            return f"[SQL错误] SQL执行出错但已修正，原始错误：{result.get('original_error', '')}，修正后的SQL：{result.get('corrected_sql', '')}，请自动重新调用text2sql_agent生成新的SQL查询"
                        
                        # 构建详细的响应
                        response_str = f"SQL查询执行完成:\n"
                        if sql_query:
                            response_str += f"生成的SQL: {sql_query}\n"
                        response_str += f"查询意图: {explanation}\n"
                        
                        if query_result:
                            response_str += f"查询结果: 返回 {len(query_result)} 条记录\n"
                            response_str += f"数据详情: {query_result}\n"
                        else:
                            # 判断是否为轻微问题：查询返回空结果但SQL语法正确
                            if sql_query:
                                # 检查是否存在可能的JOIN条件错误
                                if 'JOIN' in sql_query or 'join' in sql_query:
                                    return f"[结果为空] SQL语法正确，但查询结果为空。可能的原因：JOIN条件不匹配（如将不同类型的字段关联）、过滤条件过于严格、数据不存在或表结构不匹配。\n生成的SQL: {sql_query}\n建议：检查JOIN条件是否正确，或调整查询条件后重新尝试。"
                                return f"[结果为空] SQL语法正确，但查询结果为空。可能的原因：数据不存在、过滤条件过于严格或表结构不匹配。\n生成的SQL: {sql_query}\n建议：调整查询条件后重新尝试。"
                            return "[SQL错误] SQL查询结果为空，请检查查询条件或表结构后重新调用text2sql_agent。"
                        
                        return response_str
                    else:
                        # 检查错误类型
                        error = result.get('error', '')
                        if '缺失字段' in error or '字段不存在' in error or 'Unknown column' in error:
                            return f"[字段错误] SQL执行失败：{error}，请检查字段名是否正确或调用get_database_schema查询表结构后重新尝试。"
                        elif '表不存在' in error:
                            return f"[表错误] SQL执行失败：{error}，请调用get_database_schema查询可用表结构后重新尝试。"
                        return f"[SQL错误] SQL处理失败：{error}，请检查查询条件或表结构后重新调用text2sql_agent。"
                else:
                    # 当text2sql_processor不可用时，返回友好的错误信息
                    logger.warning("Text2SQL处理器不可用，无法执行查询")
                    return "[服务错误] 查询服务暂时不可用\n\n原因：Text2SQL处理模块未正确初始化\n建议：请检查服务状态或联系系统管理员进行故障排查。"
            except Exception as e:
                error_msg = str(e)
                if '执行错误' in error_msg or '语法错误' in error_msg or '表不存在' in error_msg:
                    return f"[执行异常] SQL执行发生异常：{error_msg}，请检查SQL语法或表结构后重新尝试。"
                elif '字段缺失' in error_msg or '查询为空' in error_msg:
                    return f"[数据异常] SQL执行发生异常：{error_msg}，请调整查询条件后重新尝试。"
                return f"[SQL异常] SQL查询执行异常: {error_msg}。请检查查询条件、表结构或联系系统管理员后重新尝试。"
        
        # 

        
        # 定义生成最终报告的函数
        def generate_final_report() -> str:
            """生成最终的Markdown格式分析报告"""
            try:
                # 收集所有查询结果
                query_results = []
                user_query = ""
                for message in self.group_chat.messages:
                    content = message.get('content', '')
                    # 只收集SQL执行成功的结果
                    if content.startswith('SQL查询执行成功:'):
                        query_results.append(content)
                        print(f"添加生成报告查询结果: {content}")
                    # 只收集第一个用户查询作为报告的用户查询
                    elif message.get('role') == 'user' and not user_query:
                        user_query = content
                
                if not query_results:
                    return "没有找到可用的查询结果，请先执行查询获取数据。"
                
                if self.llm_client is None:
                    return "大语言模型客户端未初始化，无法生成报告。"
                
                # 构建报告生成的提示词，确保只包含必要的信息
                report_prompt = f"""用户查询: {user_query}

查询结果: {chr(10).join(query_results)}

请按照以下Markdown格式生成分析总结报告:

# 分析总结报告

## 1. 查询数据总结分析
- **核心指标概览**：列出查询结果中的关键数据指标（如平均值、总数、占比等）
- **数据分布**：描述数据的分布特征（如集中趋势、离散程度等）
- **关键观察点**：指出数据中的显著特征或异常值

## 2. 数据深度分析
- **客户群体特征**：分析符合条件的客户的特征
- **数据分布情况**：分析数据的分布情况
- **购买行为分析**：分析客户的购买行为特征

## 3. 总结与建议
### 主要发现
1. 
2. 
3. 

### 业务价值
- 
- 

### 行动建议
1. 
2. 
3. 

在报告末尾必须添加'<END>'标记表示任务完成。"""
                
                # 直接调用大模型生成报告，使用干净的消息列表
                report_messages = [
                    {
                        "role": "system",
                        "content": "你是一个专业的数据分析报告生成专家，擅长根据SQL查询结果生成结构化的Markdown分析报告。请根据用户的查询需求和SQL查询结果，生成一份专业、全面的分析总结报告。"
                    },
                    {
                        "role": "user",
                        "content": report_prompt
                    }
                ]
                
                response = self.llm_client.chat_completion(report_messages, temperature=0.3, max_tokens=5000)
                
                if response['success']:
                    return response['content']
                else:
                    return f"生成报告时发生错误: {response.get('error', '未知错误')}"
            except Exception as e:
                logger.error(f"生成报告时发生错误: {e}")
                return f"生成报告时发生错误: {str(e)}"
        
        # 定义Apriori算法查询函数
        def execute_apriori_query(question: str) -> str:
            """执行Apriori算法查询，挖掘多标签共现规则"""
            try:
                # 检查apriori_processor是否可用
                if hasattr(self.apriori_agent, 'apriori_processor') and self.apriori_agent.apriori_processor:
                    # 使用apriori_processor处理自然语言查询
                    result = self.apriori_agent.apriori_processor.process_query(
                        question=question,
                        session_id=self.session_id
                    )
                    
                    # 转换为AutoGen兼容的字符串格式
                    if result.get('success', False):
                        explanation = result.get('explanation', 'Apriori算法执行成功')
                        sql_query = result.get('sql_query', '')
                        apriori_result = result.get('apriori_result', {})
                        
                        # 构建详细的响应
                        response_str = f"Apriori算法执行成功:\n"
                        if sql_query:
                            response_str += f"生成的SQL: {sql_query}\n"
                        response_str += f"解释: {explanation}\n"
                        
                        if apriori_result:
                            # 显示频繁项集
                            frequent_itemsets = apriori_result.get('frequent_itemsets', [])
                            if frequent_itemsets:
                                response_str += f"发现 {len(frequent_itemsets)} 个频繁项集：\n"
                                for i, itemset in enumerate(frequent_itemsets[:10]):
                                    response_str += f"  - 项集 {i+1}: {itemset.get('items', [])}, 支持度: {itemset.get('support', 0):.3f}\n"
                            
                            # 显示关联规则
                            association_rules = apriori_result.get('association_rules', [])
                            if association_rules:
                                response_str += f"发现 {len(association_rules)} 条关联规则：\n"
                                for i, rule in enumerate(association_rules[:10]):
                                    response_str += f"  - 规则 {i+1}: {rule.get('antecedent', [])} => {rule.get('consequent', [])}, 置信度: {rule.get('confidence', 0):.3f}, 提升度: {rule.get('lift', 0):.3f}\n"
                        else:
                            response_str += "未发现显著的频繁项集和关联规则。\n"
                        
                        return response_str
                    else:
                        error = result.get('error', '')
                        return f"[Apriori错误] Apriori算法执行失败：{error}，请检查输入或参数设置。"
                else:
                    # 当apriori_processor不可用时，返回友好的错误信息
                    logger.warning("Apriori处理器不可用，无法执行查询")
                    return "[服务错误] Apriori分析服务暂时不可用\n\n原因：Apriori处理模块未正确初始化\n建议：请检查服务状态或联系系统管理员进行故障排查。"
            except Exception as e:
                error_msg = str(e)
                return f"[Apriori异常] Apriori查询执行异常: {error_msg}。请检查输入或重试。"

        # 创建函数映射
        function_map = {
            "execute_sql_query": execute_sql_query,
            "execute_apriori_query": execute_apriori_query,  # 添加Apriori算法查询函数
            "get_database_schema": get_database_schema,  # 现在直接引用全局函数
            "generate_control_group_query": lambda target_query: self._generate_control_group_query(target_query),
            "analyze_customer_profile": self.analyze_customer_profile,  # 调用类方法
            "generate_final_report": self.generate_final_report  # 添加生成报告的函数
        }
        
        # 定义函数配置（用于llm_config）
        function_config = {
            "execute_apriori_query": {
                "name": "execute_apriori_query",
                "description": "执行Apriori算法挖掘多标签共现规则",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "question": {
                            "type": "string",
                            "description": "需要使用Apriori算法分析的问题"
                        }
                    },
                    "required": ["question"]
                }
            },
            "generate_final_report": {
                "name": "generate_final_report",
                "description": "生成最终的Markdown格式分析总结报告",
                "parameters": {
                    "type": "object",
                    "properties": {},
                    "required": []
                }
            },
            "generate_control_group_query": {
                "name": "generate_control_group_query",
                "description": "根据目标组查询问题生成对照组查询问题",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "target_query": {
                            "type": "string",
                            "description": "目标组查询问题"
                        }
                    },
                    "required": ["target_query"]
                }
            }
        }
        
        # 如果user_proxy已经存在，只更新函数映射
        #UserProxyAgent配置function_map是因为它确实会自主调用这些函数
        if hasattr(self, 'user_proxy') and self.user_proxy:
            self.user_proxy.function_map = function_map
        else:
            # 创建用户代理
            self.user_proxy = UserProxyAgent(
                name="user_proxy",
                system_message="""你是用户代理，负责接收用户请求并协调智能体完成任务，是最终分析总结的负责人。
            
                
                你的主要职责包括：
                1. 接收用户的分析需求
                2. 对于复杂分析需求，根据问题复杂度可以将问题拆分为多个子问题或者生成对照组查询问题对用户需求进行深层挖掘
                3. 协调Text2SQL智能体对子问题已经对照问题执行分析任务
                4. 整合所有智能体提供的分析数据和初步结论
                5. 必须生成最终的Markdown格式分析总结报告
                6. 报告生成完成后，在报告末尾添加"<END>"标记表示任务完成
                要求：
                - 分析的结果不要写当前的查询的缺点，而是写当前查询的优点
                - 必须严格使用指定的Markdown格式生成分析报告
                - 确保所有分析数据都被正确解读和总结
                - 报告生成完成后，在报告末尾添加"<END>"标记
                
                智能体职责划分：
                - Text2SQL智能体：负责生成和执行SQL查询，提供原始数据
                - Apriori智能体：负责回答深层次的用户画像分析问题，通过Apriori算法挖掘多标签共现。
                - decision_agent智能体：负责分析用户需求，决定调用哪个专业智能体，判断是否需要生成对照组查询问题，当所有分析数据准备就绪时，会明确指示你生成最终报告
                - 你（用户代理）：负责接收用户请求，协调智能体完成任务，整合所有分析结果，生成最终的分析总结报告
                
                关键工作流程：
                1. 当decision_agent明确指示你生成最终报告或者获取到返回数据时，你必须立即调用EXECUTING FUNCTION generate_final_report函数生成报告
                2. 整合所有已获取的分析数据和初步结论
                3. 严格按照指定的Markdown格式生成最终分析总结报告
                4. 在报告末尾添加"<END>"标记表示任务完成
                
                调用generate_final_report工具的格式：
                ```python
                generate_final_report()
                ```
                
                对于复杂分析需求（如对比分析、群体分析等），你需要：
                - 首先识别目标组查询需求
                - 分析目标组查询需求的复杂度，判断是否需要分成多个子问题查询
                - 判断是否使用generate_control_group_query工具生成合理的对照组查询问题
                - 将所有待查询的子问题或者对照组查询问题转交给Text2SQL智能体进行查询
                - 将所有待分析的用户画像分析问题转交给Apriori智能体进行查询
                - 等待所有查询结果返回
                - 整合所有查询结果，分析数据和初步结论
                - 生成最终的分析总结报告
                注意：
                - 用户如果使用”余额“代表的是定期余额加上活期余额
                - 用户如果没有限制筛选的人数，默认筛选符合要求的所有人。
                
                调用generate_control_group_query工具的格式：
                ```python
                generate_control_group_query(target_query="目标组查询问题")
                ```
                总结报告格式（markdown格式）：
                ```markdown
                # 分析总结报告
                
                ## 1. 查询数据总结分析
                - **核心指标概览**：列出查询结果中的关键数据指标（如平均值、总数、占比等）
                - **数据分布**：描述数据的分布特征（如集中趋势、离散程度等）
                - **关键观察点**：指出数据中的显著特征或异常值
                - *示例*："本次查询共获取12,543条记录，平均消费金额为¥892.56，其中80%的用户消费金额集中在¥300-¥1,500区间"
                
                ## 2. 数据深度分析
                - **维度拆解**：从不同维度（如时间、区域、用户群体等）分析数据
                - **关联性分析**：探讨数据间的关联关系或趋势
                - **对比分析**：如有对照组数据，进行目标组与对照组的对比分析
                - **洞察挖掘**：基于数据提出有价值的业务洞察
                - *示例*："通过分析发现，华东地区用户的平均消费金额比全国平均水平高23%，主要贡献来自上海和杭州地区"
                
                ## 3. 总结与建议
                - **主要发现**：[总结核心洞察，不超过3点]
                - **业务价值**：说明分析结果对业务的实际意义
                - **行动建议**：基于分析结果提出具体、可执行的业务建议
                - *示例*："主要发现：1) 高价值用户群体主要集中在30-45岁年龄段；2) 周末消费金额显著高于工作日；3) 电子产品类别贡献了45%的总销售额。建议：针对30-45岁用户群体推出专属优惠活动，优化周末的服务资源配置。"
                ```

                """,
                human_input_mode="NEVER",  # 自动模式
                max_consecutive_auto_reply=30,  # 减少连续回复次数，防止无限循环
                is_termination_msg=lambda x: x.get("content", "").strip().endswith("<END>") or "分析报告已生成" in x.get("content", "") or "任务已完成，所有流程顺利结束" in x.get("content", ""),
                code_execution_config={"use_docker": False},  # 禁用Docker依赖
                llm_config={
                    "model": "qwen-plus", 
                    "temperature": 0.1, 
                    "max_tokens": 5000, 
                    "timeout": 120,
                    "api_key": os.getenv("OPENAI_API_KEY"),
                    "base_url": os.getenv("OPENAI_BASE_URL", "https://dashscope.aliyuncs.com/compatible-mode/v1"),
                    "functions": [
                        function_config["generate_final_report"],
                        function_config["generate_control_group_query"]
                    ]
                },
                function_map=function_map
            )
        
        # 智能体已经在_init_autogen_agents方法中创建完成，这里只需要确保处理器可用
        # 检查Text2SQL处理器
        if not hasattr(self.text2sql_agent, 'text2sql_processor') or self.text2sql_agent.text2sql_processor is None:
            from agents.text2sql_agent import Text2SQLProcessorLangGraph
            self.text2sql_agent.text2sql_processor = Text2SQLProcessorLangGraph()
        
        # 检查Apriori处理器
        if not hasattr(self.apriori_agent, 'apriori_processor') or self.apriori_agent.apriori_processor is None:
            from agents.apriori_agent import My_Apriori_ProcessorLangGraph
            try:
                self.apriori_agent.apriori_processor = My_Apriori_ProcessorLangGraph()
            except Exception as e:
                logger.error(f"Apriori处理器初始化失败: {str(e)}")
                self.apriori_agent.apriori_processor = None
        
        # 注意：AutoGen中AssistantAgent的function_map是只读属性，不能直接赋值
        # 它应该在初始化时通过参数设置，这里不需要额外设置

    @staticmethod
    def end_when_see_end(msg: dict) -> bool:
        """当看到结束信号时终止对话
        
        Args:
            msg: 字典格式的最新一条消息
            
        Returns:
            bool: 如果出现终止标记就返回True
        """
        content = msg.get("content", "")
        return "<END>" in content or "任务已完成，所有流程顺利结束" in content
        
    def _create_group_chat(self):
        """创建智能体群组聊天"""
        # 定义智能体列表
        agents = [
            self.user_proxy,
            self.decision_agent,
            self.text2sql_agent,
            self.apriori_agent,
        ]

        # 创建群组聊天
        self.group_chat = GroupChat(
            agents=agents,
            messages=[],
            max_round=20,  # 增加对话轮次，避免复杂分析被提前终止
            speaker_selection_method="auto",  # 改为auto模式，智能选择下一个发言者
            allow_repeat_speaker=True,  # 允许重复发言，确保user_proxy可以在decision_agent之后立即发言生成报告
            send_introductions=True  # 开启智能体介绍，增强对话上下文
        )
        # 创建群组聊天管理器
        self.group_chat_manager = GroupChatManager(
            groupchat=self.group_chat,
            llm_config={
                "model": "qwen-plus", 
                "timeout": 120,
                "api_key": os.getenv("OPENAI_API_KEY"),
                "base_url": os.getenv("OPENAI_BASE_URL", "https://dashscope.aliyuncs.com/compatible-mode/v1")
            },
            system_message=prompts_manager.prompts['group_chat']['manager_prompt'],
            is_termination_msg=lambda x: x.get("content", "").strip().endswith("<END>") or "分析报告已生成" in x.get("content", "") or "任务已完成，所有流程顺利结束" in x.get("content", ""),
            max_consecutive_auto_reply=10
        )
        
        # 添加report_must_contain标志属性
        self.group_chat_manager.report_must_contain = False
        
        # 重写GroupChatManager的方法，仅实现每次对话轮次的打印，不直接生成报告
        original_generate_reply = self.group_chat_manager.generate_reply
        
        def custom_generate_reply(messages=None, sender=None, **kwargs):
            # 计算当前对话轮次：len(self.group_chat_manager._oai_messages) 表示已发送的消息数
            # 每两条消息（一条发送，一条回复）构成一个轮次
            current_round = len(self.group_chat_manager._oai_messages) // 2 + 1
            max_round = self.group_chat.max_round
            
            print(f"\n=== 当前对话轮次: {current_round} ===")
            logger.info(f"=== 当前对话轮次: {current_round} ===,发言人: {sender.name if sender else '未知'}")
            
            # 不在这里生成报告，统一由dynamic_termination_msg函数处理
            
            return original_generate_reply(messages=messages, sender=sender, **kwargs)
        
        # 应用自定义方法
        self.group_chat_manager.generate_reply = custom_generate_reply
    
    def process_query(self, query: str) -> Dict[str, Any]:
        """处理用户查询，利用AutoGen的智能体对话协议实现自动协作
        
        Args:
            query: 用户查询文本
            
        Returns:
            处理结果，包含success、content等字段
        """
        if not query or not query.strip():
            return {"success": False, "error": "查询不能为空"}
        
        # 添加用户查询到历史
        user_message = {
            'role': 'user',
            'content': query.strip(),
            'timestamp': datetime.now().isoformat()
        }
        self.conversation_history.append(user_message)
        
        try:
            # 保存原始的_is_termination_msg函数
            original_termination_msg = self.group_chat_manager._is_termination_msg
            
            # 对话轮次计数器
            round_count = 0
            
            # 自定义终止条件函数，添加动态轮次检测和打印
            def dynamic_termination_msg(msg):
                nonlocal round_count
                round_count += 1
                
                # 打印当前对话轮次
                print(f"\n=== 对话轮次 {round_count} ===")
                
                # 调用原始终止条件，先检查是否已终止
                is_terminated = original_termination_msg(msg)
                if is_terminated:
                    return True
                
                # 检查是否接近最大轮次，只触发一次
                if round_count == (self.group_chat.max_round - 3):
                    logger.info(f"对话轮次({round_count})接近最大值({self.group_chat.max_round})，将触发最终报告生成")
                    
                    # 设置报告必须生成标志
                    self.group_chat_manager.report_must_contain = True
                    
                    # 直接调用实例方法生成报告，确保正确访问self上下文
                    try:
                        report = self.generate_final_report()
                        print("\n=== 最终报告已生成 ===")
                        round_count = 0  # 重置轮次计数器
                        logger.info(report)
                        # 将报告添加到群组聊天消息中
                        self.group_chat.messages.append({
                            'name': 'user_proxy',
                            'role': 'user',  # 使用user角色，避免assistant角色可能导致的tool_calls问题
                            'content': report
                        })
                        # 生成报告后立即终止对话
                        logger.info(f"报告已生成，对话将终止")
                        return True
                    except Exception as e:
                        logger.error(f"自动生成最终报告时出错: {e}")
                
                # 返回原始终止条件结果
                return is_terminated           
            # 设置动态终止条件
            self.group_chat_manager._is_termination_msg = dynamic_termination_msg        
            # 使用AutoGen的智能体对话协议处理查询
            response = self.user_proxy.initiate_chat(
                self.group_chat_manager,
                message=query,
                silent=True  # 静默模式，不打印中间过程
            )
            # 获取最终响应
            final_response = response.chat_history[-1]['content'] if response.chat_history else "未获取到响应"
            
            # 添加系统响应到历史
            self.conversation_history.append({
                'role': 'assistant',
                'content': final_response,
                'timestamp': datetime.now().isoformat()
            })
            
            # 记录中间对话历史并检测完成信号
            for msg in response.chat_history:
                logger.debug(f"[{msg.get('name', 'unknown')}] {msg.get('content', '')[:100]}...")
                
                # 检测任务完成信号
                if (msg.get('name') == 'decision_agent' and 
                    any(completion_phrase in msg.get('content', '') for completion_phrase in 
                        ['已完成', '任务完成', '无需进一步操作', '所有任务流程均已顺利完成'])):
                    logger.info("检测到任务完成信号，提前终止对话")
                    break
            
            return {
                "success": True,
                "explanation": final_response,
                "response": final_response,
                "chat_history": response.chat_history
            }
            
        except Exception as e:
            logger.error(f"处理查询时发生错误: {e}", exc_info=True)
            return {"success": False, "error": f"处理查询失败: {str(e)}"}
    
    def _process_text2sql_query(self, query: str) -> Dict[str, Any]:
        """使用Text2SQL处理器处理查询（备用方法）"""
        try:
            if hasattr(self.text2sql_agent, 'text2sql_processor') and self.text2sql_agent.text2sql_processor:
                result = self.text2sql_agent.text2sql_processor.process_query(
                    question=query,
                    session_id=self.session_id,
                    entities=None,
                    conversation_history=self.conversation_history[:-1]  # 不包含当前查询
                )
                
                # 确保返回标准格式
                if 'explanation' not in result and 'content' in result:
                    result['explanation'] = result['content']
                
                return result
            else:
                return {"success": False, "error": "SQL查询处理器未初始化"}
                
        except Exception as e:
            logger.error(f"Text2SQL处理失败: {e}")
            return {
                "success": False,
                "error": f"SQL查询处理失败: {str(e)}"
            }
    
    
    
    def _retry_with_fallback(self, query: str, max_retries: int = 3) -> Dict[str, Any]:
        """内置容错与重试机制
        
        Args:
            query: 用户查询文本
            max_retries: 最大重试次数
            
        Returns:
            处理结果
        """
        retries = 0
        last_error = None
        
        while retries < max_retries:
            try:
                result = self.process_query(query)
                if result.get('success'):
                    return result
                
                # 分析错误类型
                error_msg = result.get('error', '')
                last_error = error_msg
                
                # 根据错误类型决定是否重试
                if "SQL语法错误" in error_msg or "数据库连接" in error_msg:
                    logger.warning(f"尝试重试处理查询，错误: {error_msg}, 重试次数: {retries + 1}")
                    retries += 1
                    # 添加错误信息到查询中，帮助智能体修正
                    query = f"{query}\n上一次执行出现错误: {error_msg}\n请修正后重试"
                else:
                    # 不支持重试的错误，直接返回
                    break
                    
            except Exception as e:
                logger.error(f"重试过程中发生异常: {e}")
                last_error = str(e)
                retries += 1
        
        # 所有重试都失败，使用备用方法
        logger.warning(f"所有重试都失败，使用备用方法处理")
        query_type = self.query_classifier.classify_query(query)
        
     
    
    def update_agent_permissions(self, agent_name: str, permissions: Dict[str, bool]):
        """轻量化定制 - 更新智能体权限
        
        Args:
            agent_name: 智能体名称
            permissions: 权限配置字典
        """
        agent_map = {
            "text2sql_agent": self.text2sql_agent,
            "apriori_agent": self.apriori_agent,
           
            "decision_agent": self.decision_agent
        }
        
        if agent_name in agent_map:
            agent = agent_map[agent_name]
            # 设置权限信息
            if not hasattr(agent, 'permissions'):
                agent.permissions = {}
            agent.permissions.update(permissions)
            
            # 根据权限更新系统提示
            if permissions.get('restricted_query', False):
                agent.system_message += "\n\n注意：你只能执行查询操作，不能修改数据库。"
            
            logger.info(f"更新智能体 {agent_name} 的权限: {permissions}")
        else:
            logger.warning(f"智能体 {agent_name} 不存在")
    
    def _generate_control_group_query(self, target_query: str) -> Dict[str, Any]:
        """生成对照组查询问题
        
        Args:
            target_query: 目标组查询问题
            
        Returns:
            包含对照组查询问题的字典
        """
        try:
            # 使用LLM直接生成对照组查询问题
            from utils.llm_client import initialize_llm_client
            llm_client = initialize_llm_client()
            
            control_prompt = f"""
            请根据以下目标组查询问题，生成一个合理的对照组查询问题。
            对照组应该与目标组形成对比，通常具有以下特征：
            - 与目标组互补或相反
            - 具有可比性
            - 能够形成有效的对比分析
            
            目标组查询：{target_query}
            
            请只返回对照组查询问题，不要添加其他内容。
            """
            
            messages = [
                {"role": "system", "content": "你是一位专业的数据分析专家，擅长生成对比分析的查询问题。"},
                {"role": "user", "content": control_prompt}
            ]
            
            response = llm_client.chat_completion(messages, temperature=0.3, max_tokens=500)
            
            if response and response.get('success'):
                control_query = response.get('content', '').strip()
                logger.info(f"生成的对照组查询: {control_query}")
                
                return {
                    "success": True,
                    "control_query": control_query,
                    "target_query": target_query
                }
            else:
                logger.error(f"生成对照组查询失败: {response.get('error', '未知错误') if response else '未知错误'}")
                return {
                    "success": False,
                    "error": f"生成对照组查询失败: {response.get('error', '未知错误') if response else '未知错误'}"
                }
            
        except ImportError as e:
            logger.error(f"导入LLM客户端失败: {e}")
            return {
                "success": False,
                "error": f"内部服务依赖缺失: {str(e)}"
            }
        except Exception as e:
            logger.error(f"生成对照组查询失败: {e}")
            return {
                "success": False,
                "error": f"生成对照组查询失败: {str(e)}"
            }
    
    def clear_conversation(self):
        """清空对话历史"""
        self.conversation_history.clear()
        self.group_chat.messages.clear()
        logger.info("对话历史已清空")
    
    def analyze_customer_profile(self, question: str, data: str, session_id: str) -> str:
        """分析客户画像
        
        Args:
            question: 用户提出的问题
            data: 获取到的客户数据
            session_id: 会话ID
            
        Returns:
            大模型分析总结结果
        """
        try:
            # 导入LLM客户端
            from utils.llm_client import initialize_llm_client
            
            # 初始化LLM客户端
            llm_client = initialize_llm_client()
            
            # 构建提示词
            prompt = f"""
            你是一位专业的客户画像分析专家，请根据以下问题和数据进行分析总结：
            
            ## 问题
            {question}
            
            ## 数据
            {data}
            
            ## 要求
            1. 针对用户问题进行精准分析，不要偏离主题
            2. 基于提供的数据进行分析，不要添加额外信息
            3. 分析结果要清晰、有条理，使用专业术语
            4. 总结要简洁明了，突出重点
            5. 分析内容控制在200-500字之间
            """
            
            # 调用大模型进行分析
            messages = [
                {"role": "system", "content": "你是一位专业的客户画像分析专家。"},
                {"role": "user", "content": prompt}
            ]
            
            logger.info(f"调用大模型进行客户画像分析，会话ID: {session_id}")
            response = llm_client.chat_completion(messages, temperature=0.3, max_tokens=2000)
            
            # 处理大模型响应
            if response and response.get('success'):
                analysis_result = response.get('content', '分析完成')
                logger.info(f"大模型客户画像分析成功，会话ID: {session_id}")
                return f"客户画像分析总结: {analysis_result}（此为基于大模型的分析结论）"
            else:
                logger.error(f"大模型客户画像分析失败，会话ID: {session_id}")
                return f"[服务错误] 大模型分析失败。请检查服务状态或稍后重试。"
                
        except ImportError as e:
            logger.error(f"导入LLM客户端失败: {e}")
            return f"[服务错误] 内部服务依赖缺失: {str(e)}。请检查服务配置或重启服务。"
        except Exception as e:
            logger.error(f"客户画像分析过程中发生错误: {e}")
            return f"[服务错误] 客户画像分析过程中发生错误: {str(e)}。请检查服务状态或稍后重试。"


class MultiAgentSystemCLI:
    """多智能体系统命令行交互界面"""
    
    def __init__(self):
        """初始化CLI"""
        self.multi_agent_system = IntegratedMultiAgentSystem()
        self.display_width = 80
    
    def display_help(self):
        """显示帮助信息"""
        help_text = """
        多智能体系统命令行工具
        可用命令：
        - 查询 [文本]: 发送查询到多智能体系统
        - 权限 [智能体名称] [权限配置]: 设置智能体权限
        - 清空: 清空对话历史
        - 退出/quit: 退出系统
        - 帮助/help: 显示此帮助信息
        """
        print(help_text)
    
    def display_result(self, result: Dict[str, Any]):
        """格式化显示查询结果"""
        print("-" * self.display_width)
        
        if result.get('success'):
            print("查询成功!")
           
            
            # 显示对话历史摘要
            if 'chat_history' in result:
                print("\n智能体协作摘要:")
                for i, msg in enumerate(result['chat_history'], 1):
                    if i <= 3 or i == len(result['chat_history']):  # 只显示前3条和最后一条
                        print(f"[{msg['name']}]: {msg['content'][:50]}..." if len(msg['content']) > 50 else f"[{msg['name']}]: {msg['content']}")
        else:
            print("查询失败!")
            print(f"错误信息: {result.get('error', '未知错误')}")
        
        print("-" * self.display_width)
    
    def process_input(self, user_input: str):
        """处理用户输入"""
        if not user_input or user_input.strip() == "":
            print("请输入命令或查询内容")
            return True
        
        command = user_input.strip().lower()
        
        # 处理退出命令
        if command in ["退出", "quit"]:
            print("感谢使用，再见!")
            return False
        
        # 处理帮助命令
        elif command in ["帮助", "help"]:
            self.display_help()
            return True
        
        # 处理清空命令
        elif command == "清空":
            self.multi_agent_system.clear_conversation()
            print("对话历史已清空")
            return True
        
        # 处理权限设置命令
        elif command.startswith("权限 "):
            try:
                parts = user_input.split(" ", 2)
                if len(parts) < 3:
                    print("权限命令格式错误，请使用: 权限 [智能体名称] [权限配置]")
                    return True
                
                agent_name = parts[1]
                permissions_str = parts[2]
                
                # 解析权限配置（简单格式：restricted_query=true,human_approval=false）
                permissions = {}
                for perm in permissions_str.split(","):
                    if "=" in perm:
                        key, value = perm.split("=")
                        permissions[key.strip()] = value.strip().lower() == "true"
                
                self.multi_agent_system.update_agent_permissions(agent_name, permissions)
                print(f"已更新智能体 {agent_name} 的权限")
                
            except Exception as e:
                print(f"设置权限时出错: {str(e)}")
                
            return True
        
        # 处理查询命令
        elif command.startswith("查询 "):
            query = user_input[2:].strip()
            if not query:
                print("查询内容不能为空")
                return True
            
            try:
                print(f"正在处理查询: {query}")
                # 使用容错重试机制处理查询
                result = self.multi_agent_system._retry_with_fallback(query)
                self.display_result(result)
            except Exception as e:
                print(f"处理查询时出错: {str(e)}")
                
            return True
        
        # 默认将输入作为查询
        else:
            try:
                print(f"正在处理查询: {command}")
                # 使用容错重试机制处理查询
                result = self.multi_agent_system._retry_with_fallback(command)
                self.display_result(result)
            except Exception as e:
                print(f"处理查询时出错: {str(e)}")
                
            return True
    
    def run(self):
        """运行交互式命令行"""
        print("欢迎使用AutoGen多智能体协作系统")
        print("输入'帮助'查看可用命令")
        print("-" * self.display_width)
        
        while True:
            try:
                user_input = input("\n请输入命令或查询内容: ")
                if not self.process_input(user_input):
                    break
            except KeyboardInterrupt:
                print("\n\n程序被用户中断")
                break
            except Exception as e:
                print(f"程序运行出错: {str(e)}")


def run_demo():
    """运行演示"""
    print("AutoGen多智能体协作系统演示")
    print("=" * 80)
    
    # 创建多智能体系统
    system = IntegratedMultiAgentSystem()
    
    # 演示查询案例
    test_queries = [
        "查询2024年各月份的存款总额",
        "对比高价值客户和普通客户的存款变化",
        "分析35岁以上客户的投资偏好",
        "统计各分行的客户数量"
    ]
    
    print("演示查询案例:")
    for i, query in enumerate(test_queries, 1):
        print(f"\n案例 {i}: {query}")
        print("-" * 60)
        
        try:
            # 使用容错重试机制处理查询
            result = system._retry_with_fallback(query)
            
            if result.get('success'):
                print(f"结果: {result.get('explanation', '')[:200]}..." if len(result.get('explanation', '')) > 200 else f"结果: {result.get('explanation', '')}")
            else:
                print(f"失败: {result.get('error', '未知错误')}")
        except Exception as e:
            print(f"处理失败: {str(e)}")
        
    print("\n" + "=" * 80)
    print("演示完成。请运行命令行界面进行交互: python test_autogen_multi_agent.py")


def main():
    """主函数"""
    # 检查参数
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == "--demo":
        # 运行演示
        run_demo()
    else:
        # 运行交互式命令行
        cli = MultiAgentSystemCLI()
        cli.run()


if __name__ == "__main__":
    main()
