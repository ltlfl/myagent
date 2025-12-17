from typing import TypedDict, List, Dict, Any, Optional
from langgraph.graph import StateGraph, END
import logging
import re
from prompt.prompts_manager import prompts_manager
from utils.llm_client import initialize_llm_client
import json
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading
import os
# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# 初始化LLM客户端
llm = initialize_llm_client()

class AgentState(TypedDict):
    current_query: str
    enhanced_query: Dict[str, str]  # 增强后的查询, 格式：{"问题1": "text2sql", "问题2": "apriori"}
    current_sub_query: Optional[str]  # 当前正在处理的子问题
    current_sub_query_type: Optional[str]  # 当前正在处理的子问题类型
    sql_result: Dict[str, Any]  # 包含每个子问题的SQL查询结果的键值对
    apriori_result: Dict[str, Any]  # 包含每个子问题的Apriori关联规则结果的键值对
    report: str
    counter: int
    processed_sub_queries: List[str]  # 已处理的子问题列表

class PureLangGraphSystem:
    def __init__(self):
        # 初始化所有处理器（替代AutoGen智能体）
        from text2sql_module.text2sql_processor_langgraph import Text2SQLProcessorLangGraph
        from text2sql_module.huaxiang_Apriori import My_Apriori_ProcessorLangGraph
        self.text2sql_processor = Text2SQLProcessorLangGraph()
        self.apriori_processor = My_Apriori_ProcessorLangGraph()
        
        # 初始化线程池
        # 限制最大线程数为3，确保API并行数量不超过3，避免429错误
        self.max_workers = 5
        self.executor = ThreadPoolExecutor(max_workers=self.max_workers)
        logger.info(f"初始化线程池，最大线程数: {self.max_workers}")
        
        # 线程安全锁，用于保护共享状态
        self.lock = threading.Lock()
        
        # 构建工作流
        self.workflow = self._build_workflow()
    
    def __del__(self):
        # 确保线程池被正确关闭
        try:
            self.executor.shutdown(wait=True)
            logger.info("线程池已关闭")
        except Exception as e:
            logger.error(f"关闭线程池时发生错误: {e}")
    
    def _build_workflow(self):
        """构建纯LangGraph工作流"""
        workflow = StateGraph(AgentState)
        
        # 决策节点：拆分查询为子问题并分配类型
        workflow.add_node("decision", self.decision_node)
        
        # 并行处理节点：使用线程池并行处理所有子问题
        workflow.add_node("parallel_process", self.parallel_process)
        
        # 报告生成节点
        workflow.add_node("report", self.report_node)
        
        # 定义流程
        workflow.set_entry_point("decision")
        
        # 决策节点完成后，直接进入并行处理节点
        workflow.add_edge("decision", "parallel_process")
        
        # 并行处理完成后，直接生成报告
        workflow.add_edge("parallel_process", "report")
        
        workflow.add_edge("report", END)
        
        return workflow.compile()
    
    def decision_node(self, state: AgentState):
        """决策节点：将用户查询拆分为子问题并分配查询类型"""
        import re  # 确保re模块在函数内部可用
        query = state["current_query"]
        
        # 使用内部方法获取查询类型提示词
        prompt_template = prompts_manager._create_query_type_prompt()
        
        prompt = prompt_template.format(query=query)
        
        # 使用LLM客户端进行查询类型判断和子问题拆分
        messages = [
            {"role": "user", "content": prompt}
        ]
        response = llm.chat_completion(messages)
        
        enhanced_query = {}
        if response['success']:
            try:
                # 解析LLM返回的JSON格式
                llm_content = response['content'].strip()
                # 清理可能的额外字符
                if llm_content.startswith('```json'):
                    llm_content = llm_content[7:]
                if llm_content.endswith('```'):
                    llm_content = llm_content[:-3]
                llm_content = llm_content.strip()
                
                # 尝试解析JSON
                try:
                    parsed_content = json.loads(llm_content)
                except json.JSONDecodeError:
                    # 如果JSON解析失败，检查是否为混合格式
                    if '生成数据类型：' in llm_content:
                        # 提取'生成数据类型：'后面的JSON部分
                        match = re.search(r'生成数据类型：\s*({[\s\S]*})', llm_content)
                        if match:
                            json_part = match.group(1)
                            try:
                                parsed_content = json.loads(json_part)
                            except json.JSONDecodeError:
                                # 如果JSON部分仍然解析失败，抛出原始异常
                                raise
                        else:
                            # 如果无法提取JSON部分，检查是否为带有中文冒号的非标准格式
                            if 'query：' in llm_content:
                                # 提取query：后的内容
                                match = re.search(r'query："([^"]+)"', llm_content)
                                if match:
                                    query_content = match.group(1)
                                    # 转换为标准格式
                                    parsed_content = {query_content: "text2sql"}
                                else:
                                    # 如果无法提取，抛出原始异常
                                    raise
                            else:
                                # 抛出原始异常
                                raise
                    # 检查是否为带有中文冒号的非标准格式
                    elif 'query：' in llm_content:
                        # 提取query：后的内容
                        match = re.search(r'query："([^"]+)"', llm_content)
                        if match:
                            query_content = match.group(1)
                            # 转换为标准格式
                            parsed_content = {query_content: "text2sql"}
                        else:
                            # 如果无法提取，抛出原始异常
                            raise
                    else:
                        # 抛出原始异常
                        raise
                
                # 检查解析结果的格式
                if isinstance(parsed_content, dict):
                    # 处理可能的格式问题
                    enhanced_query = {}
                    for key, value in parsed_content.items():
                        if isinstance(value, dict):
                            # 如果值是字典，说明是嵌套格式，提取内部的键值对
                            enhanced_query.update(value)
                        elif isinstance(value, str) and re.match(r'^问题\d+$', key):
                            # 只有当键是严格的"问题1"、"问题2"等格式时，才认为是格式错误
                            # 这是一个修复逻辑，将"问题1": "查询内容": "type" 转换为 "查询内容": "type"
                            # 首先检查字符串是否包含": "，表示可能是键值对
                            if ': "' in value:
                                try:
                                    # 尝试提取真正的查询和类型
                                    query_content, query_type = value.split(': "', 1)
                                    query_type = query_type.rstrip('"')
                                    enhanced_query[query_content.strip()] = query_type.strip()
                                except ValueError:
                                    # 如果分割失败，使用原始值
                                    enhanced_query[key] = value
                            else:
                                # 可能是LLM返回的格式错误，将键作为查询内容
                                enhanced_query[key] = value
                        else:
                            # 正常格式，直接使用
                            enhanced_query[key] = value
                
                logger.info(f"成功解析查询类型和子问题: {enhanced_query}")

            except json.JSONDecodeError as e:
                logger.error(f"JSON解析失败: {e}")
                logger.error(f"LLM返回的原始内容: {llm_content}")
                # 如果解析失败，将原始查询作为单个子问题
                enhanced_query = {query: "text2sql"}
        
        if not enhanced_query or len(enhanced_query) == 0:
            # 如果没有生成任何子问题，将原始查询作为单个子问题
            enhanced_query = {query: "text2sql"}
            logger.info(f"没有生成子问题，使用原始问题回答")
        
        # 初始化处理状态
        return {
            "enhanced_query": enhanced_query,
            "processed_sub_queries": [],
            "counter": state["counter"]
        }
    
    def parallel_process(self, state: AgentState):
        """并行处理节点：使用线程池并行处理所有子问题"""
        enhanced_query = state["enhanced_query"]
        initial_sql_result = state["sql_result"].copy()
        initial_apriori_result = state["apriori_result"].copy()
        initial_processed = state["processed_sub_queries"].copy()
        
        # 结果收集器
        results = {
            "sql": {},
            "apriori": {}
        }
        
        # 提交所有子问题到线程池
        futures = []
        for sub_query, query_type in enhanced_query.items():
            if query_type == "text2sql":
                # 为每个text2sql子问题创建独立的处理器实例，确保线程安全
                future = self.executor.submit(self._process_text2sql_subquery, sub_query)
                futures.append((sub_query, "text2sql", future))
            elif query_type == "apriori":
                # 为每个apriori子问题创建独立的处理器实例，确保线程安全
                future = self.executor.submit(self._process_apriori_subquery, sub_query)
                futures.append((sub_query, "apriori", future))
            else:
                logger.warning(f"未知的查询类型: {query_type}，跳过此子问题: {sub_query}")
        
        # 等待所有任务完成并收集结果
        processed_count = 0
        for sub_query, query_type, future in futures:
            try:
                result = future.result()
                with self.lock:  # 确保结果收集的线程安全
                    if query_type == "text2sql":
                        results["sql"][sub_query] = result
                    elif query_type == "apriori":
                        results["apriori"][sub_query] = result
                    initial_processed.append(sub_query)
                    processed_count += 1
                logger.info(f"已完成子问题处理: {sub_query} (类型: {query_type})")
            except Exception as e:
                logger.error(f"处理子问题时发生错误: {sub_query} (类型: {query_type})，错误: {e}")
        
        # 合并结果
        initial_sql_result.update(results["sql"])
        initial_apriori_result.update(results["apriori"])
        
        logger.info(f"并行处理完成，共处理了 {processed_count} 个子问题")
        
        return {
            "sql_result": initial_sql_result,
            "apriori_result": initial_apriori_result,
            "processed_sub_queries": initial_processed,
            "counter": state["counter"] + processed_count,  # 更新计数器
            "next_node": "report"  # 直接生成报告
        }
    
    def _process_text2sql_subquery(self, sub_query: str):
        """处理单个text2sql子问题的辅助方法，创建独立的处理器实例"""
        from text2sql_module.text2sql_processor_langgraph import Text2SQLProcessorLangGraph
        import time
        import asyncio
        import threading
        processor = Text2SQLProcessorLangGraph()  # 创建独立实例确保线程安全
        thread_id = threading.current_thread().ident
        logger.info(f"线程 {thread_id} 开始处理text2sql子问题: {sub_query}")
        start_time = time.time()
        time.sleep(1)  # 添加1秒延迟，控制API调用频率
        # 使用asyncio.run()执行异步方法
        result = asyncio.run(processor.process_query(question=sub_query))
        end_time = time.time()
        logger.info(f"线程 {thread_id} 完成处理text2sql子问题: {sub_query}，耗时: {end_time - start_time:.2f}秒")
        return result
    
    def _process_apriori_subquery(self, sub_query: str):
        """处理单个apriori子问题的辅助方法，创建独立的处理器实例"""
        from text2sql_module.huaxiang_Apriori import My_Apriori_ProcessorLangGraph
        import time
        import asyncio
        import threading
        processor = My_Apriori_ProcessorLangGraph()  # 创建独立实例确保线程安全
        thread_id = threading.current_thread().ident
        logger.info(f"线程 {thread_id} 开始处理apriori子问题: {sub_query}")
        start_time = time.time()
        time.sleep(1)  # 添加1秒延迟，控制API调用频率
        # 使用asyncio.run()执行异步方法
        result = asyncio.run(processor.process_query(question=sub_query))
        end_time = time.time()
        logger.info(f"线程 {thread_id} 完成处理apriori子问题: {sub_query}，耗时: {end_time - start_time:.2f}秒")
        return result
    
    def select_next_subquery(self, state: AgentState):
        """选择下一个要处理的子问题"""
        enhanced_query = state["enhanced_query"]
        processed = state["processed_sub_queries"]
        
        # 找出所有未处理的子问题
        remaining_queries = [q for q in enhanced_query if q not in processed]
        
        if not remaining_queries:
            # 所有子问题都已处理完成
            return {"counter": state["counter"], "next_node": "report"}
        
        # 过滤掉空的子问题
        non_empty_queries = [q for q in remaining_queries if q.strip()]
        
        if not non_empty_queries:
            # 如果所有剩余子问题都为空，直接生成报告
            return {"counter": state["counter"], "next_node": "report"}
        
        # 选择第一个非空的未处理子问题
        next_query = non_empty_queries[0]
        logger.info(f"选择下一个子问题: {next_query}")
        query_type = enhanced_query[next_query]
        
        # 更新当前处理的子问题
        return {
            "current_sub_query": next_query,
            "current_sub_query_type": query_type,
            "counter": state["counter"]
        }

    def text2sql_node(self, state: AgentState):
        """Text2SQL节点（处理单个子问题）"""
        sub_query = state["current_sub_query"]
        
        result = self.text2sql_processor.process_query(
            question=sub_query
        )
        
        # 将结果添加到sql_result字典中
        new_sql_result = state["sql_result"].copy()
        new_sql_result[sub_query] = result
        
        # 标记该子问题已处理
        new_processed = state["processed_sub_queries"].copy()
        new_processed.append(sub_query)
        
        return {
            "sql_result": new_sql_result,
            "processed_sub_queries": new_processed,
            "counter": state["counter"]
        }
    
    def apriori_node(self, state: AgentState):
        """Apriori节点（处理单个子问题）"""
        sub_query = state["current_sub_query"]
        
        result = self.apriori_processor.process_query(
            question=sub_query
        )
        
        # 将结果添加到apriori_result字典中
        new_apriori_result = state["apriori_result"].copy()
        new_apriori_result[sub_query] = result
        
        # 标记该子问题已处理
        new_processed = state["processed_sub_queries"].copy()
        new_processed.append(sub_query)
        
        return {
            "apriori_result": new_apriori_result,
            "processed_sub_queries": new_processed,
            "counter": state["counter"]
        }

    def after_processing(self, state: AgentState):
        """处理节点后的条件判断"""
        # 增加计数器
        new_counter = state["counter"] + 1
        
        # 如果超过最大判断次数（避免死循环）
        if new_counter >= 50:  # 增加最大次数，因为要处理多个子问题
            return {"counter": new_counter, "next_node": "report"}
        
        # 检查是否还有未处理的子问题
        enhanced_query = state["enhanced_query"]
        processed = state["processed_sub_queries"]
        remaining_queries = [q for q in enhanced_query if q not in processed]
        
        # 如果没有剩余子问题，直接生成报告
        if not remaining_queries:
            return {"counter": new_counter, "next_node": "report"}
        
        # 检查剩余子问题是否都为空
        all_empty = all(not q.strip() for q in remaining_queries)
        if all_empty:
            return {"counter": new_counter, "next_node": "report"}
        
        # 如果还有有效的未处理子问题，继续处理
        return {"counter": new_counter, "next_node": "select_next_subquery"}

    def report_node(self, state: AgentState):
        """报告生成节点（替代report_agent）"""
  
        # 获取报告生成提示词并格式化
        report_prompt_template = prompts_manager.prompts['common']['report_prompt']
        report_prompt = report_prompt_template.format(
            question=state["current_query"],
            sql_result=state["sql_result"],
            apriori_result=state["apriori_result"]
        )
        
        # 使用LLM客户端生成报告
        messages = [
            {"role": "user", "content": report_prompt}
        ]
        response = llm.chat_completion(messages)
        
        if response['success']:
            logger.info(f"报告生成成功:response['content']，内容长度: {len(response['content'])} 字符")
            return {"report": response['content'], "counter": state["counter"]}
        else:
            return {"report": f"报告生成失败: {response['error']}", "counter": state["counter"]}
    
   
        
    
    def process_query(self, query: str):
        """处理查询的主入口"""
        # 初始化状态
        initial_state = {
            "current_query": query,
            "enhanced_query": {},
            "current_sub_query": None,
            "current_sub_query_type": None,
            "sql_result": {},
            "apriori_result": {},
            "report": "",
            "counter": 0,
            "processed_sub_queries": []
        }   
        
        # 执行工作流，这个recursion_limit是langgraph自带的参数，防止死循环
        final_state = self.workflow.invoke(initial_state,config={'recursion_limit': 100} )
        return final_state
if __name__ == "__main__":
    agent = PureLangGraphSystem()
    query = "自动分析2024年存款情况"
    result = agent.process_query(query)
    print(result["report"])
