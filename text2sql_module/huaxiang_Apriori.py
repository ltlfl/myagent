"""
My_Apriori模块 - 基于LangGraph实现的Apriori对数据库内容进行规则挖掘
1.	传递数据库画像表的字段，让模型判断需要选哪些字段（3个）
2.	获取这三个字段的内容写成指定格式
3.	实现Apriori规则挖掘
4.	总结
"""
import os
import sys
import json
import logging
from utils.database import db_manager
# 添加项目根目录到Python路径，解决模块导入问题
project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
if project_root not in sys.path:
    sys.path.append(project_root)
    logging.info(f"已将项目根目录添加到Python路径: {project_root}")
# 导入dotenv来加载.env文件
try:
    from dotenv import load_dotenv
    load_dotenv()
    # 尝试从text2sql_module目录加载.env文件
    module_dir = os.path.dirname(os.path.abspath(__file__))
    env_path = os.path.join(module_dir, '.env')
    if os.path.exists(env_path):
        load_dotenv(dotenv_path=env_path)
        logging.info(f"从 {env_path} 加载环境变量成功")
except ImportError:
    logging.warning("python-dotenv 未安装，无法自动加载.env文件")

from typing import Dict, List, Any, Optional, TypedDict
from langchain_openai import ChatOpenAI
from langchain_community.utilities import SQLDatabase

from langchain_core.messages import HumanMessage, AIMessage, SystemMessage
from langchain_core.prompts import ChatPromptTemplate

from prompt.prompts_manager import prompts_manager
from langgraph.graph import StateGraph, END

# 配置日志 - 使用统一的日志模块
from logger_set import get_logger
logger = get_logger(__name__)

# 定义LangGraph状态
def default_state():
    return {
        "original_query": "",
        "field_info": "",
        "execution_result": {},
        "session_id": "",
        "sql_error": "",
        "refined_sql": "",
        "initial_sql": "",
        "generated_sql": "",
        "retry_count": 0,
        "empty_result": False,
        "error": "",
        "apriori_result": {},
        "success": False,
        "transaction_count": 0,
        "min_support": 0.0,
        "min_confidence": 0.0,
        "target_sql": None
    }

class apriori_State(TypedDict):
    original_query: str
    field_info: str
    execution_result: Dict[str, Any]
    session_id: str
    sql_error: str
    refined_sql: str
    initial_sql: str
    generated_sql: str
    retry_count: int
    empty_result: bool
    error: str
    apriori_result: Dict[str, Any]
    success: bool
    transaction_count: int
    min_support: float
    min_confidence: float
    target_sql: Optional[str]

class My_Apriori_ProcessorLangGraph:
    """
    My_Apriori_ProcessorLangGraph - 基于LangGraph实现的Apriori对数据库内容进行规则挖掘
    """
    
    # 类级缓存变量，用于存储数据库表信息，避免重复查询
    _table_info_cache = None
    
    def __init__(self, db_uri: Optional[str] = None, model_name: str = "qwen-plus"):
        """
        初始化My_Apriori_ProcessorLangGraph
        
        Args:
            db_uri: 数据库连接URI
            model_name: 使用的模型名称
        """
        self.db_uri = db_uri or os.getenv('URI', 'mysql+pymysql://root:123456@localhost:3306/mysql2')
        self.model_name = model_name
        
        # 初始化模型配置
        self.openai_api_key = os.getenv('QWEN_API_KEY') or os.getenv('OPENAI_API_KEY')
        self.openai_api_base = os.getenv('OPENAI_BASE_URL', 'https://dashscope.aliyuncs.com/compatible-mode/v1')
        
        # 初始化组件
        self._init_database()
        self._init_model()
        self._init_prompts()
        self._init_workflow()
        
        logger.info(f"My_Apriori_ProcessorLangGraph初始化完成，模型: {model_name}")
    
    def _init_database(self):
        """初始化数据库连接"""
        try:
            # 直接使用全局的db_manager，不再需要SQLDatabase实例
            self.db_manager = db_manager
            logger.info("数据库连接初始化成功")
        except Exception as e:
            logger.error(f"数据库连接初始化失败: {e}")
            raise
    
    def _init_model(self):
        """初始化语言模型"""
        try:
            # 再次尝试获取环境变量，确保最新值 
            self.model = ChatOpenAI(
                model=self.model_name,
                openai_api_key= "sk-820e321dee794acea8332b3ce2e6abc5",
                openai_api_base=self.openai_api_base,
                temperature=0.1
            )
            
            # 初始化model_coder，用于SQL错误分析和修正
            self.model_coder = ChatOpenAI(
                model=self.model_name,
                openai_api_key= "sk-820e321dee794acea8332b3ce2e6abc5",
                openai_api_base=self.openai_api_base,
                temperature=0.1
            )

            logger.info("语言模型初始化成功")
            
        except Exception as e:
            logger.error(f"语言模型初始化失败: {e}")
            # 不抛出异常，允许模块继续运行
            self.model = None
            self.model_coder = None
    
    def _clean_sql_query(self, sql_query: str) -> str:
        """清洗SQL查询"""
        import json
        if not isinstance(sql_query, str):
            return str(sql_query)
        
        cleaned = sql_query.strip()
        
        # 首先尝试从JSON格式中提取SQL
        if cleaned.startswith('{') and '"sql":' in cleaned:
            try:
                json_data = json.loads(cleaned)
                if 'sql' in json_data and isinstance(json_data['sql'], str):
                    cleaned = json_data['sql'].strip()
            except json.JSONDecodeError:
                pass
        
        # 提取代码块中的SQL内容
        if "```sql" in cleaned:
            start = cleaned.find("```sql") + 6
            end = cleaned.find("```", start)
            if end != -1:
                cleaned = cleaned[start:end].strip()
        elif "```" in cleaned:
            start = cleaned.find("```") + 3
            end = cleaned.find("```", start)
            if end != -1:
                cleaned = cleaned[start:end].strip()
        
        # 移除常见前缀和后缀
        prefixes = ["SQLQuery:", "SQL:", "Query:", "sql:", "SQLResult", "Result:", "Answer:"]
        for prefix in prefixes:
            if cleaned.startswith(prefix):
                cleaned = cleaned[len(prefix):].strip()
            if cleaned.endswith(prefix):
                cleaned = cleaned[:-len(prefix)].strip()
        
        # 提取SQL关键字开始的内容
        sql_keywords = ['SELECT', 'INSERT', 'UPDATE', 'DELETE', 'WITH', 'SHOW', 'DESCRIBE']
        for keyword in sql_keywords:
            pos = cleaned.upper().find(keyword)
            if pos != -1:
                cleaned = cleaned[pos:].strip()
                break
        
        return cleaned
    
    def _format_result_for_explanation(self, execution_result: Dict[str, Any]) -> str:
        """将执行结果格式化为适合解释的文本格式"""
        try:
            data = execution_result.get('data', [])
            if not data:
                return "查询结果为空"
            
            result_text = "查询结果：\n"
            
            # 处理表头
            if data and isinstance(data[0], dict):
                headers = list(data[0].keys())
                result_text += "\t".join(headers) + "\n"
                result_text += "-" * (len(headers) * 12) + "\n"
            
            # 处理数据行
            for i, row in enumerate(data):
                if isinstance(row, dict):
                    row_text = "\t".join(str(v) for v in row.values())
                elif hasattr(row, '__iter__') and not isinstance(row, (str, bytes)):
                    row_text = "\t".join(str(item) for item in row)
                else:
                    row_text = str(row)
                
                result_text += f"{i+1}. {row_text}\n"
            
            return result_text
        except Exception as e:
            logger.error(f"格式化结果失败: {e}")
            return f"格式化结果失败: {str(e)}"
    
    def _init_prompts(self):
        """初始化提示词 - 所有提示词均从prompts_manager统一获取"""
        try:
            try:
                # 注意：这里不需要创建query_chain，因为字段选择不是直接生成SQL
                # 我们只需要提示词模板用于后续的字段选择
                sql_generation_prompt = prompts_manager.get_prompt('intent_parsing', 'Apriori_need_field_prompt')
                self.field_selection_prompt = ChatPromptTemplate.from_messages([
                    ("system", sql_generation_prompt),
                    ("human", "数据库信息:\n{table_info}\n用户问题:\n{input}")
                ])
            except Exception as e:
                logger.error(f"SQL生成提示词初始化失败: {e}")
                self.query_chain = None
            
            # 初始化解释生成提示词
            try:
                explanation_template = prompts_manager.get_prompt('text2sql', 'apriori_explanation')
                if not explanation_template:
                    # 如果获取失败，创建默认模板
                    logger.warning("解释提示词模板为空，使用默认模板")
                    explanation_template = ChatPromptTemplate.from_template(
                        "请基于以下信息提供解释:\n问题: {input}\nApriori算法结果: {apriori_result}"
                    )
                else:
                    # 确保使用ChatPromptTemplate
                    from langchain_core.prompts import PromptTemplate
                    if isinstance(explanation_template, PromptTemplate):
                        # 将PromptTemplate转换为ChatPromptTemplate
                        explanation_template = ChatPromptTemplate.from_template(explanation_template.template)
                
                # 只有当模型初始化成功时才创建解释链
                if self.model:
                    from langchain_core.output_parsers import StrOutputParser
                    self.explanation_chain = explanation_template | self.model | StrOutputParser()
                    logger.debug("解释链初始化成功")
                else:
                    self.explanation_chain = None
                    logger.warning("模型未初始化成功，无法创建解释链")
            except Exception as e:
                logger.error(f"解释生成提示词初始化失败: {e}")
                self.explanation_chain = None
            
        except Exception as e:
            logger.error(f"提示词初始化失败: {e}")
            raise
    def _init_workflow(self):
        """初始化LangGraph工作流"""
        try:    
            # 创建状态图
            self.graph = StateGraph(apriori_State)  # 关键修复

            # 添加节点
            self.graph.add_node("get_field", self._get_field_node)
            self.graph.add_node("get_data", self._get_data_node)
            self.graph.add_node("Apriori_Algorithm", self._Apriori_Algorithm_node)
            self.graph.add_node("explain_result", self._explain_result_node)

            # 设置入口点
            self.graph.set_entry_point("get_field")
   
            # 添加边
            self.graph.add_edge("get_field", "get_data")
            self.graph.add_edge("get_data", "Apriori_Algorithm")
            self.graph.add_edge("Apriori_Algorithm", "explain_result")
            self.graph.add_edge("explain_result", END)
            
            
            # 编译图
            self.app = self.graph.compile()
            
            logger.info("LangGraph工作流初始化成功")
        except Exception as e:
            logger.error(f"LangGraph工作流初始化失败: {e}")
            raise
    def _get_field_node(self, state: apriori_State) -> Dict[str, Any]:
        """获取表中的字段，再通过大模型获取其中需要的字段节点"""
        try:
            # 获取数据库表信息，确保LLM使用正确的字段名
            table_info_json_str = self.get_table_info()
            
            input = state.get('original_query', '')
            # 使用正确的变量名调用format_prompt
            field_prompt = self.field_selection_prompt.format_prompt(
                input=input,
                table_info=table_info_json_str
            )
            
            field_response = self.model.invoke(field_prompt.to_messages())
            field_info = field_response.content.strip()
            print(f"##########_get_field_node获取到的字段信息: {field_info}")

            return {"field_info": field_info}
        except Exception as e:
            logger.error(f"_get_field_node获取字段信息失败: {e}")
            raise
    
    def _get_data_node(self, state: apriori_State) -> Dict[str, Any]:
        """根据获取到的字段信息field_info，获取字段数据"""
        try:
            # 获取字段信息
            field_info = state.get('field_info', '')
            if not field_info:
                logger.error("_get_data_node: 字段信息为空")
                return {"execution_result": {}, "sql_error": "字段信息为空"}
            
            # 初始化sql_query变量，避免在异常处理时未定义
            sql_query = ""
            
            # 获取生成数据的SQL
            sql_generation_prompt = prompts_manager.get_prompt('text2sql', 'get_Apriori_need_data_prompt')
            user_input = field_info + "请根据以上字段信息，获取字段数据"
            # 直接使用sql_generation_prompt作为提示词模板
            # 获取数据库表信息
            table_info_json_str = self.get_table_info()
            
            
            # 直接使用模型生成SQL查询
            if self.model:
                # 准备提示词参数
                # 注意：table_info_json_str包含大括号，需要特殊处理
                # 先将JSON字符串中的{和}转义，避免被format_prompt错误解析
                escaped_table_info = table_info_json_str.replace('{', '{{').replace('}', '}}')
                
                prompt_params = {
                    "table_info": escaped_table_info,
                    "question": user_input,
                    "top_k": 100  # 设置合理的默认值
                }
                
                # 格式化提示词
                formatted_prompt = sql_generation_prompt.format_prompt(**prompt_params)
                
                # 执行模型调用生成SQL
                response = self.model.invoke(formatted_prompt.to_messages())
                sql_query = response.content.strip()
                logger.info(f"_get_data_node生成的SQL查询: {sql_query}")
                
                # 清洗SQL查询，提取纯SQL语句
                sql_query = self._clean_sql_query(sql_query)
                logger.info(f"_get_data_node清洗后的SQL查询: {sql_query}")
                
                # 执行SQL并获取结果
                result = self.db_manager.execute_query(sql_query)
                
                logger.info(f"_get_data_node执行SQL返回结果: {result}")
                
                # 处理查询结果
                if isinstance(result, list):
                    data = result
                elif hasattr(result, '__iter__') and not isinstance(result, (str, dict)):
                    data = list(result)
                else:
                    data = [result] if result is not None else []
                print(f"_get_data_node处理后的结果: {data}")
            
                # 保存原始结果
                raw_result = result
                
                # 格式转换：将字典列表转换为纯值列表的格式
                def convert_to_list_format(data_list):
                    """将字典列表转换为纯值列表格式 [[值1, 值2, 值3], [值1, 值2, 值3], ...]"""
                    if not data_list or not isinstance(data_list[0], dict):
                        return data_list
                    
                    converted_list = []
                    for item in data_list:
                        # 提取字典的值并转换为列表
                        values_list = list(item.values())
                        converted_list.append(values_list)
                    
                    return converted_list
                
                # 应用格式转换
                converted_data = convert_to_list_format(data)
                logger.info(f"_get_data_node转换后的结果格式: {converted_data}")
                
                # 计算实际行数
                row_count = len(data) if isinstance(data, list) else 1
                
                logger.info(f"_get_data_node执行成功，返回{row_count}行结果")
                
                # 构建执行结果
                execution_result = {
                    'success': True,
                    'data': converted_data,
                    'row_count': row_count,
                    'raw_result': raw_result,
                    'sql_query': sql_query
                }
                
                return {
                    'execution_result': execution_result,
                    'row_count': row_count,
                    'initial_sql': sql_query,  # 保存初始生成的SQL
                    'success': True
                }
            else:
                logger.error("模型未初始化成功，无法创建SQL查询链")
                return {"execution_result": {}, "sql_error": "模型未初始化成功"}
        except Exception as e:
            logger.error(f"_get_data_node获取字段数据失败: {e}")
            error_message = str(e)
            # 将生成的SQL保存到state中，以便重试机制使用
            state['initial_sql'] = sql_query
            # 直接调用智能重试机制
            return self._retry_with_error_analysis(state, error_message)

    def _retry_with_error_analysis(self, state: apriori_State, error_message: str) -> Dict[str, Any]:
        """基于错误分析的智能重试机制"""
        try:
            # 与_execute_sql_node保持一致的SQL获取逻辑
            sql_query = state.get('refined_sql', state.get('generated_sql', state.get('initial_sql', '')))
            original_query = state.get('original_query', '')
            print(f"**************_retry_with_error_analysis执行SQL: {sql_query}\
                    ****************原sql语句执行错误的原因是{error_message}")  
            
            logger.info(f"开始智能重试，分析错误: {error_message}")
            
            # 获取数据库表信息用于错误分析（现在是JSON字符串）
            table_info_json_str = self.get_table_info()
            
            # 直接使用默认表名，因为get_table_info()返回的是字段列表而不是表名映射
            table_name = "customer_complete_profile"
            table_info_str = f"可用表名: {table_name}"
            
            # 构建更智能的错误分析提示词
            error_analysis_template = prompts_manager.get_prompt('common', 'error_analysis_prompt')
            error_analysis_prompt = error_analysis_template.format(
                original_query=original_query,
                sql_query=sql_query,
                error_message=error_message,
                table_info_str=table_info_str
            )
            
            # 调用大模型分析错误并修正SQL
            response = self.model_coder.invoke([HumanMessage(content=error_analysis_prompt)])
            corrected_sql = response.content.strip()
            
            # 清理修正后的SQL
            corrected_sql = self._clean_sql_query(corrected_sql)
            
            logger.info(f"大模型修正后的SQL: {corrected_sql}")

            # 尝试执行修正后的SQL
            try:
                result = self.db_manager.execute_query(corrected_sql)
                
                # 处理查询结果
                if isinstance(result, list):
                    data = result
                elif hasattr(result, '__iter__') and not isinstance(result, (str, dict)):
                    data = list(result)
                else:
                    data = [result] if result is not None else []
                
                # 保存原始结果
                raw_result = result
                
                # 计算实际行数
                row_count = len(data) if isinstance(data, list) else 1
                
                logger.info(f"重试成功，修正后的SQL执行成功，返回{row_count}行结果")
                
                execution_result = {
                    'success': True,
                    'data': data,
                    'row_count': row_count,
                    'raw_result': raw_result,
                    'original_error': error_message,
                    'corrected_sql': corrected_sql
                }
                
                return {
                    'execution_result': execution_result,
                    'row_count': row_count,
                    'refined_sql': corrected_sql,  # 更新状态中的SQL
                    'success': True
                }
                
            except Exception as retry_error:
                logger.error(f"重试执行仍然失败: {retry_error}")
                return {
                    'error': f'SQL执行失败: {error_message}，且重试修正后仍然失败: {str(retry_error)}',
                    'success': False
                }
                
        except Exception as analysis_error:
            logger.error(f"错误分析过程失败: {analysis_error}")
            return {
                'error': f'SQL执行失败: {error_message}，且错误分析过程失败: {str(analysis_error)}',
                'success': False
            }

    def _Apriori_Algorithm_node(self, state: apriori_State) -> Dict[str, Any]:
        """Apriori算法节点：执行频繁项集挖掘和关联规则分析"""
        try:
            execution_result = state.get('execution_result', {})
            row_count = state.get('row_count', 0)
            
            if not execution_result.get('success', False):
                logger.error("数据获取失败，无法执行Apriori算法")
                return {"apriori_result": {}, "success": False, "error": "数据获取失败"}
            
            # 获取执行结果中的数据
            data = execution_result.get('data', [])
            
            if not data:
                logger.warning("没有可用数据执行Apriori算法")
                return {"apriori_result": {}, "success": False, "error": "没有可用数据"}
            
            logger.info(f"开始执行Apriori算法，数据行数: {row_count}")
            
            # 调用Apriori算法处理数据
            # 注意：这里需要导入Apriori算法的实现，假设已经在utils.L_Apriori中定义
            from utils.L_Apriori import L_Apriori
            
            # 数据格式转换：将SQL结果转换为Apriori算法需要的格式
            # 假设数据是二维列表，每个元素是一个事务的项目集合
            transactions = []
            for row in data:
                # 处理不同格式的结果
                if isinstance(row, dict):
                    # 如果是字典类型，取所有非空值
                    transaction = [str(v) for v in row.values() if v is not None]
                elif hasattr(row, '__iter__') and not isinstance(row, (str, bytes)):
                    # 如果是可迭代对象，转换为字符串列表
                    transaction = [str(item) for item in row if item is not None]
                else:
                    # 其他情况，转换为单个元素列表
                    transaction = [str(row)]
                
                if transaction:
                    transactions.append(transaction)
            
            if not transactions:
                logger.warning("转换后没有有效事务数据")
                return {"apriori_result": {}, "success": False, "error": "转换后没有有效事务数据"}
            
            logger.info(f"转换后事务数量: {len(transactions)}")
            
            # 设置Apriori算法参数
            min_support = 0.1  # 降低最小支持度
            min_confidence = 0.5  # 降低最小置信度
            
            # 调用Apriori算法生成频繁项集和关联规则
            apriori_instance = L_Apriori(transactions)
            frequent_itemsets, support_data, rules = apriori_instance.Apriori_Algorithm(minSupport=min_support, minConf=min_confidence)
            logger.info(f"生成频繁项集数量: {sum(len(level) for level in frequent_itemsets)}")
            logger.info(f"生成关联规则数量: {len(rules)}")
            
            # 输出详细的频繁项集信息以便分析
            logger.info(f"频繁项集详情: {frequent_itemsets}")
            logger.info(f"支持度数据: {support_data}")
            logger.info(f"生成的规则: {rules}")
            
            # 格式化结果
            apriori_result = {
                'frequent_itemsets': [],
                'association_rules': []
            }
            
            # 格式化频繁项集
            for level in frequent_itemsets:
                for itemset in level:
                    support = support_data.get(itemset, 0)
                    apriori_result['frequent_itemsets'].append({
                        'items': list(itemset),
                        'support': support
                    })
            
            # 格式化关联规则
            for rule in rules:
                antecedent, consequent, confidence = rule
                apriori_result['association_rules'].append({
                    'antecedent': list(antecedent),
                    'consequent': list(consequent),
                    'confidence': confidence
                })
            
            logger.info("Apriori算法执行完成")
            logger.info(f"Apriori算法执行结果: {apriori_result}[:20]")
            
            
            return {
                'apriori_result': apriori_result,
                'success': True,
                'transaction_count': len(transactions),
                'min_support': min_support,
                'min_confidence': min_confidence
            }
            
        except Exception as e:
            logger.error(f"Apriori算法执行失败: {e}")
            return {"apriori_result": {}, "success": False, "error": str(e)}
    
    def _explain_result_node(self, state: apriori_State) -> Dict[str, Any]:
        """生成解释节点"""
        try:
            input = state.get('original_query', '')
            apriori_result = state.get('apriori_result', {})
            execution_result = state.get('execution_result', {})
            
            if not execution_result.get('success', False):
                return {
                    'explanation': f"查询执行失败：{execution_result.get('error', '未知错误')}",
                    'success': False
                }

            # 直接将结构化数据传递给大模型，让它进行分析
            explanation = self.explanation_chain.invoke({
                'input': input,
                'apriori_result': str(apriori_result)
            })
            logger.info(f"生成的解释: {explanation.strip()}")
            return {
                'explanation': explanation.strip(),
                'success': True
            }
        except Exception as e:
            logger.error(f"解释生成失败: {e}")
            return {
                'explanation': f"已执行SQL查询，但生成解释时出错：{str(e)}",
                'success': False
            }
    
    def get_table_info(self) -> str:
        """
        获取数据库表信息
        使用类级缓存避免重复查询数据库
        
        Returns:
            str: 表信息的JSON字符串
        """
        try:
            # 检查缓存是否存在
            if My_Apriori_ProcessorLangGraph._table_info_cache is not None:
                logger.info("使用缓存的数据库表结构信息")
                return My_Apriori_ProcessorLangGraph._table_info_cache
            
            logger.info("缓存不存在，从数据库获取表结构信息")
            # 导入数据库管理器
            from utils.database import db_manager
            
            # 获取customer_complete_profile表的字段信息
            fields_info = db_manager.get_all_customer_complete_profile()
            
            # 构建表信息JSON
            table_info_json = {
                'success': True,
                'table_count': 1,
                'tables': ['customer_complete_profile'],
                'table_info': {
                    'customer_complete_profile': {
                        'fields': [f"{field['COLUMN_NAME']}" for field in fields_info],
                        'fields_detailed': fields_info
                    }
                },
                'relationships': []
            }
            
            # 将结果存入缓存
            table_info_str = json.dumps(table_info_json, ensure_ascii=False)
            My_Apriori_ProcessorLangGraph._table_info_cache = table_info_str
            return table_info_str

        except Exception as e:
            logger.error(f"获取表信息失败: {e}")
            error_json = {
                'success': False,
                'error': str(e),
                'table_count': 0,
                'tables': [],
                'table_info': {},
                'relationships': []
            }
            return json.dumps(error_json, ensure_ascii=False)
    
    async def process_query(self, question: str, target_sql: str = None, session_id: str = 'default') -> Dict[str, Any]:
        """
        处理自然语言查询（保持与原始接口相同）
        
        Args:
            question: 用户的问题
            session_id: 会话ID
            entities: 解析出的实体信息（已不再使用）
            conversation_history: 完整的会话历史记录（已不再使用）
            
        Returns:
            处理结果字典
        """
        try:
            logger.info(f"处理查询 [{session_id}]: {question}")
            
            # 初始化状态
            logger.info(f"process_query有没有接受到这个target_sql: {target_sql}")
            initial_state = default_state()
            initial_state.update({
                'original_query': question, 
                'session_id': session_id,
                'target_sql': target_sql  # 保持向后兼容
            })
            
            # 执行工作流
            result = await self.app.ainvoke(initial_state)
            
            # 构建与原始处理器相同格式的响应
            if result.get('success', False):
                # 与_execute_sql_node保持一致的SQL获取逻辑，优先使用refined_sql，其次generated_sql，最后initial_sql
                sql_query = result.get('refined_sql', result.get('generated_sql', result.get('initial_sql', '')))
                response = {
                    'success': True,
                    'input': question,  
                    'initial_sql': result.get('initial_sql', ''),
                    'sql_query': sql_query,
                    'execution_result': result.get('execution_result', {}),
                    'explanation': result.get('explanation', ''),
                    'row_count': result.get('row_count', 0),
                    'session_id': session_id,
                    'metadata': {
                        'model': self.model_name,
                        'db_uri': self.db_uri.split('@')[-1] if '@' in self.db_uri else 'unknown'
                    }
                }
                
                # 添加Apriori算法结果
                if result.get('apriori_result'):
                    response['apriori_result'] = result['apriori_result']
                    response['transaction_count'] = result.get('transaction_count', 0)
                    response['min_support'] = result.get('min_support', 0.0)
                    response['min_confidence'] = result.get('min_confidence', 0.0)
                
                logger.info(f"查询处理成功")
              
                print('-------------------***************----')
                return response
            else:
                response = {
                    'success': False,
                    'error': result.get('error', '未知错误'),
                    'session_id': session_id
                }
                # 添加更多调试信息
                if result.get('initial_sql'):
                    response['initial_sql'] = result['initial_sql']
                # 使用与成功响应相同的SQL获取逻辑
                sql_query = result.get('refined_sql', result.get('generated_sql', result.get('initial_sql', '')))
                if sql_query:
                    response['sql_query'] = sql_query
                logger.error(f"查询处理失败: {response['error']}")
                return response
                
        except Exception as e:
            logger.error(f"查询处理失败: {e}")
            return {
                'success': False,
                'error': f'查询处理失败: {str(e)}',
                'session_id': session_id
            }


