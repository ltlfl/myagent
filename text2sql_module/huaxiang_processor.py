"""
银行客户画像生成处理器
使用LangGraph实现的银行客户画像构建工作流
"""
import os
import sys
# 将项目根目录添加到Python路径
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
import logging
import traceback
from langchain_community.utilities import SQLDatabase
from langchain_openai import ChatOpenAI
# 导入提示词管理器
from prompt.prompts_manager import prompts_manager
from typing import Dict, Any, List, Optional, TypedDict
from langgraph.graph import StateGraph, END
from logger_set import get_logger
# 配置日志
logger = get_logger(__name__)
logger.setLevel(logging.INFO)

# 定义LangGraph状态结构
class ProfileState(TypedDict):
    # 数据库相关信息
    db_uri: str
    database: str
    tables: List[str]
    selected_table: str
    table_schema: List[Dict[str, Any]]
    
    # 画像生成过程信息
    profile_categories: List[Dict[str, Any]]  # 初步生成的画像种类
    current_category: Optional[Dict[str, Any]]  # 当前处理的画像种类
    generated_sqls: List[Dict[str, Any]]  # 生成的SQL语句列表
    current_sql: Optional[str]  # 当前处理的SQL语句
    current_sql_info: Optional[Dict[str, Any]]  # 当前SQL的详细信息
    
    # 用户交互信息
    user_confirmation: Optional[bool]  # 用户确认状态
    
    # 执行结果信息
    execution_results: List[Dict[str, Any]]  # 执行结果
    current_result: Optional[Dict[str, Any]]  # 当前执行结果
    
    # 错误处理信息
    error: Optional[str]  # 错误信息
    error_type: Optional[str]  # 错误类型
    retry_count: int  # 重试次数
    success: bool  # 处理是否成功

# 定义默认状态
def default_profile_state() -> ProfileState:
    return {
        # 数据库相关信息
        "db_uri": os.getenv('URI', 'mysql+pymysql://root:123456@localhost:3306/mysql2'),
        "database": "",
        "tables": [],
        "selected_table": "",
        "table_schema": [],
        
        # 画像生成过程信息
        "profile_categories": [],
        "current_category": None,
        "generated_sqls": [],
        "current_sql": None,
        "current_sql_info": None,
        
        # 用户交互信息
        "user_confirmation": None,
        
        # 执行结果信息
        "execution_results": [],
        "current_result": None,
        
        # 错误处理信息
        "error": None,
        "error_type": None,
        "retry_count": 0,
        "success": False
    }

class BankProfileProcessor:
    """
    银行客户画像生成处理器
    基于LangGraph实现的完整画像生成工作流
    """
    
    def __init__(self, db_uri: Optional[str] = None, model_name: str = "qwen-plus"):
        """
        初始化画像生成处理器
        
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
        self._init_workflow()
        
        logger.info(f"银行客户画像处理器初始化完成，模型: {model_name}")
    
    def _init_database(self):
        """初始化数据库连接"""
        try:
            self.db = SQLDatabase.from_uri(self.db_uri)
            logger.info("数据库连接初始化成功")
        except Exception as e:
            logger.error(f"数据库连接初始化失败: {e}")
            raise
    
    def _init_model(self):
        """初始化语言模型"""
        try:
            self.model = ChatOpenAI(
                model=self.model_name,
                openai_api_key=self.openai_api_key or "sk-820e321dee794acea8332b3ce2e6abc5",
                openai_api_base=self.openai_api_base,
                temperature=0.1
            )
            logger.info("语言模型初始化成功")
        except Exception as e:
            logger.error(f"语言模型初始化失败: {e}")
            self.model = None
    
    def _init_workflow(self):
        """初始化LangGraph工作流"""
        try:
            # 创建状态图
            self.workflow = StateGraph(ProfileState)
            
            # 添加节点
            self.workflow.add_node("get_tables", self._get_tables)
            self.workflow.add_node("get_table_schema", self._get_table_schema)
            self.workflow.add_node("generate_profile_categories", self._generate_profile_categories)
            self.workflow.add_node("generate_profile_sqls", self._generate_profile_sqls)
            self.workflow.add_node("confirm_sql", self._confirm_sql)
            self.workflow.add_node("execute_sql", self._execute_sql)
            self.workflow.add_node("optimize_sql", self._optimize_sql)
            self.workflow.add_node("finalize", self._finalize)
            
            # 添加边
            self.workflow.set_entry_point("get_tables")
            self.workflow.add_edge("get_tables", "get_table_schema")
            self.workflow.add_edge("get_table_schema", "generate_profile_categories")
            self.workflow.add_edge("generate_profile_categories", "generate_profile_sqls")
            self.workflow.add_edge("generate_profile_sqls", "confirm_sql")
            self.workflow.add_edge("confirm_sql", "execute_sql")
            self.workflow.add_edge("execute_sql", "finalize")
            self.workflow.add_edge("optimize_sql", "execute_sql")
            
            # 添加条件边
            self.workflow.add_conditional_edges(
                "execute_sql",
                self._should_optimize_sql,
                {"optimize": "optimize_sql", "finalize": "finalize"}
            )
            
            # 编译工作流
            self.app = self.workflow.compile()
            logger.info("LangGraph工作流初始化成功")
        except Exception as e:
            logger.error(f"工作流初始化失败: {e}")
            raise
    
    def _get_tables(self, state: ProfileState) -> ProfileState:
        """
        获取数据库中所有表名
        
        Args:
            state: 当前状态
            
        Returns:
            更新后的状态
        """
        try:
            # 获取所有表名
            tables = []
            result = self.db.run("SHOW TABLES")
            
            # 解析结果 - 处理两种可能的格式：
            # 1. 标准表格格式
            # 2. Python列表字符串格式 (如: "[('table1',), ('table2',)]")
            if result.strip().startswith('[('):
                # 处理Python列表字符串格式
                import ast
                table_tuples = ast.literal_eval(result.strip())
                tables = [t[0] for t in table_tuples]
            else:
                # 处理标准表格格式
                for line in result.strip().split('\n'):
                    if line and not line.startswith('+') and not line.startswith('|'):
                        tables.append(line.strip())
            
            logger.info(f"获取到数据库表: {tables}")
            
            # 选择第一个表作为默认表（实际应用中可能需要用户选择）
            ######################################这里选择我们使用哪个表：tables[0],########################
            selected_table = tables[5] if tables else ""
            
            # 从连接字符串中提取数据库名
            import re
            match = re.search(r'/(\w+)\?', self.db_uri)
            database = match.group(1) if match else ""
            return {
                "tables": tables,
                "selected_table": selected_table,
                "database": database
            }
        except Exception as e:
            logger.error(f"获取表名失败: {e}")
            return {
                "error": str(e),
                "error_type": "database_error",
                "success": False
            }
    
    def _get_table_schema(self, state: ProfileState) -> ProfileState:
        """
        获取选定表的字段信息
        
        Args:
            state: 当前状态
            
        Returns:
            更新后的状态
        """
        try:
            if not state["selected_table"]:
                raise ValueError("未选择表")
            
            # 获取表结构
            table_name = state["selected_table"]
            logger.info(f"获取表 {table_name} 的结构")
            schema_result = self.db.run(f"DESCRIBE `{table_name}`")
            
            table_schema = []
            
            # 尝试多种格式解析表结构
            try:
                # 尝试1: 解析Python列表字符串格式
                if schema_result.strip().startswith('['):
                    import ast
                    columns = ast.literal_eval(schema_result.strip())
                    if columns:
                        # 假设是元组列表，检查第一个元素的长度
                        if len(columns[0]) >= 3:
                            for col in columns:
                                table_schema.append({
                                    "column_name": col[0],
                                    "data_type": col[1],
                                    "column_key": col[3] if len(col) > 3 else ""
                                })
                else:
                    # 尝试2: 解析表格格式
                    lines = schema_result.strip().split('\n')
                    for line in lines:
                        if line and '|' in line and not line.startswith('+'):
                            parts = [p.strip() for p in line.strip('| ').split('|')]
                            if len(parts) >= 3:
                                table_schema.append({
                                    "column_name": parts[0],
                                    "data_type": parts[1],
                                    "column_key": parts[3] if len(parts) > 3 else ""
                                })
            except Exception as e:
                logger.warning(f"尝试解析表结构失败，使用备用方法: {e}")
                # 尝试3: 使用SQLDatabase的get_table_info方法
                try:
                    table_info = self.db.get_table_info([table_name])
                    logger.info(f"从get_table_info获取的表信息: {table_info}")
                    # 简单解析表信息字符串
                    import re
                    columns = re.findall(r"(\w+)\s+(\w+.*?)(?:,\s*|\))", table_info)
                    for col in columns:
                        if len(col) >= 2:
                            table_schema.append({
                                "column_name": col[0],
                                "data_type": col[1],
                                "column_key": ""
                            })
                except Exception as e2:
                    logger.error(f"所有表结构解析方法都失败了: {e2}")
            
            logger.info(f"获取到表结构: {table_schema}")
            
            return {
                "table_schema": table_schema
            }
        except Exception as e:
            logger.error(f"获取表结构失败: {e}")
            return {
                "error": str(e),
                "error_type": "database_error",
                "success": False
            }
    
    def _generate_profile_categories(self, state: ProfileState) -> ProfileState:
        """
        根据表结构和字段信息，生成适合的画像种类
        
        Args:
            state: 当前状态
            
        Returns:
            更新后的状态，包含生成的画像种类
        """
        import json
        import traceback
        
        try:
            table_schema = state["table_schema"]
            table_name = state["selected_table"]
            
            logger.info(f"根据表结构生成画像种类: {table_name}")
            
            # 获取优化后的分析提示词
            analysis_prompt = prompts_manager.get_prompt('text2sql', 'huaxiang_analysis_prompt')
            
            # 调用大模型生成画像分类
            prompt = analysis_prompt.format(table_schema=table_schema, table_name=table_name)
            response = self.model.invoke(prompt)
            
            # 解析生成的画像分类
            response_content = response.content.strip()
            categories_data = json.loads(response_content)
            profile_categories = categories_data.get("profile_categories", [])
            
            logger.info(f"生成的画像种类: {profile_categories}")
            
            return {
                "profile_categories": profile_categories,
                "success": True
            }
        except Exception as e:
            logger.error(f"生成画像种类失败: {e}")
            traceback.print_exc()
            return {
                "error": str(e),
                "error_type": "generation_error",
                "success": False
            }
    
    def _generate_profile_sqls(self, state: ProfileState) -> ProfileState:
        """
        根据画像种类生成SQL语句
        
        Args:
            state: 当前状态
            
        Returns:
            更新后的状态
        """
        import json
        import re
        import traceback
        
        try:
            profile_categories = state["profile_categories"]
            table_name = state["selected_table"]
            table_schema = state["table_schema"]
            
            logger.info(f"根据画像种类生成SQL语句，共{len(profile_categories)}种画像")
            
            # 获取源表字段信息（包含字段名和类型）
            table_fields_with_types = []
            if isinstance(table_schema, list):
                # 如果table_schema是列表（每个元素是包含column_name和data_type的字典）
                for col in table_schema:
                    if 'column_name' in col:
                        field_info = {
                            'name': col['column_name'],
                            'type': col.get('data_type', '')
                        }
                        table_fields_with_types.append(field_info)
            elif isinstance(table_schema, str):
                # 如果table_schema是字符串（SQL DDL语句）
                fields_match = re.findall(r'`([^`]+)`\s+([^,]+)', table_schema)
                for field_name, field_type in fields_match:
                    table_fields_with_types.append({
                        'name': field_name,
                        'type': field_type.strip()
                    })
            
            # 提取字段名列表，保持向后兼容
            table_fields = [field['name'] for field in table_fields_with_types]
            
            # 获取优化后的SQL生成提示词
            sql_prompt = prompts_manager.get_prompt('text2sql', 'huaxiang_sql_generation')
            
            generated_sqls = []
            
            for category in profile_categories:
                try:
                    # 调用大模型生成SQL
                    prompt = sql_prompt.format(
                        profile_category=json.dumps(category),
                        table_name=table_name,
                        table_fields=json.dumps(table_fields_with_types)
                    )
                    model = ChatOpenAI(
                                model="qwen3-coder-30b-a3b-instruct",
                                openai_api_key="sk-820e321dee794acea8332b3ce2e6abc5",
                                openai_api_base="https://dashscope.aliyuncs.com/compatible-mode/v1",
                                temperature=0.1
                            )
                    response = model.invoke(prompt)
                    
                    # 提取SQL语句
                    sql = response.content.strip()
                    
                    generated_sqls.append({
                        "sql": sql,
                        "profile_type": category.get("type", "unknown"),
                        "profile_category": category,
                        "status": "pending_confirmation",
                        "segments": category.get("segments", []),
                        "description": category.get("description", "")
                    })
                    
                    logger.info(f"生成画像SQL成功: {category.get('description', '')}")
                    logger.info(f"生成的SQL: {sql}")
                    
                except Exception as e:
                    logger.error(f"生成单个画像SQL失败: {e}")
                    traceback.print_exc()
                    continue
            
            logger.info(f"画像SQL生成完成，共生成{len(generated_sqls)}条SQL语句")
            
            return {
                "generated_sqls": generated_sqls,
                "success": len(generated_sqls) > 0
            }
        except Exception as e:
            logger.error(f"生成画像SQL语句失败: {e}")
            traceback.print_exc()
            return {
                "error": str(e),
                "error_type": "sql_generation_error",
                "success": False
            }
    
    def _confirm_sql(self, state: ProfileState) -> ProfileState:
        """
        等待用户确认SQL执行（实际应用中可能需要与前端交互）
        
        Args:
            state: 当前状态
            
        Returns:
            更新后的状态
        """
        try:
            # 这里简化处理，默认确认执行所有SQL
            # 实际应用中应该返回给前端让用户确认
            logger.info("模拟用户确认执行所有SQL语句")
            
            return {
                "user_confirmation": True
            }
        except Exception as e:
            logger.error(f"用户确认处理失败: {e}")
            return {
                "error": str(e),
                "error_type": "confirmation_error",
                "success": False
            }
    
    def _execute_sql(self, state: ProfileState) -> ProfileState:
        """
        执行画像SQL语句
        
        Args:
            state: 当前状态
            
        Returns:
            更新后的状态
        """
        try:
            if not state["user_confirmation"]:
                raise ValueError("用户未确认执行SQL")
            
            execution_results = []
            
            for sql_info in state["generated_sqls"]:
                if sql_info["status"] == "pending_confirmation":
                    try:
                        import sqlparse
                        # 使用sqlparse正确分割多条SQL语句（处理字符串中的分号等情况）
                        sql_statements = sqlparse.split(sql_info["sql"])
                        # 过滤掉空语句
                        sql_statements = [stmt.strip() for stmt in sql_statements if stmt.strip()]
                        
                        # 逐条执行SQL语句
                        for sql_stmt in sql_statements:
                            if sql_stmt:
                                result = self.db.run(sql_stmt)
                                logger.info(f"执行SQL语句: {sql_stmt}")
                        
                        execution_results.append({
                            "sql": sql_info["sql"],
                            "profile_type": sql_info.get("profile_type", "unknown"),
                            "status": "success",
                            "message": f"画像生成成功"
                        })
                        
                        # 更新SQL状态
                        sql_info["status"] = "success"
                    except Exception as e:
                        execution_results.append({
                            "sql": sql_info["sql"],
                            "profile_type": sql_info.get("profile_type", "unknown"),
                            "status": "error",
                            "message": f"执行失败: {str(e)}"
                        })
                        
                        # 更新SQL状态
                        sql_info["status"] = "error"
            
            #logger.info(f"SQL执行结果: {execution_results}")
            
            return {
                "execution_results": execution_results,
                "generated_sqls": state["generated_sqls"],
                "success": all(result["status"] == "success" for result in execution_results)
            }
        except Exception as e:
            logger.error(f"SQL执行处理失败: {e}")
            return {
                "error": str(e),
                "error_type": "execution_error",
                "success": False
            }
    
    def _should_optimize_sql(self, state: ProfileState) -> str:
        """
        判断是否需要优化SQL
        
        Args:
            state: 当前状态
            
        Returns:
            下一步操作: "optimize" 或 "finalize"
        """
        # 检查是否有执行失败的SQL
        failed_results = [result for result in state["execution_results"] if result["status"] == "error"]
        
        # 检查重试次数
        if failed_results and state["retry_count"] < 3:
            return "optimize"
        else:
            return "finalize"
    
    def _optimize_sql(self, state: ProfileState) -> ProfileState:
        """
        优化执行失败的SQL语句
        
        Args:
            state: 当前状态
            
        Returns:
            更新后的状态
        """
        try:
            # 实现SQL优化逻辑
            # 这里简单增加重试计数，避免无限循环
            retry_count = state.get("retry_count", 0) + 1
            logger.info(f"SQL优化 - 重试计数: {retry_count}")
            
            return {
                "retry_count": retry_count,
                "error": None,  # 清除之前的错误
                "error_type": None
            }
        except Exception as e:
            logger.error(f"SQL优化失败: {e}")
            return {
                "error": str(e),
                "error_type": "optimization_error",
                "success": False
            }
    
    def _finalize(self, state: ProfileState) -> ProfileState:
        """
        完成画像生成过程
        
        Args:
            state: 当前状态
            
        Returns:
            更新后的状态
        """
        try:
            logger.info("画像生成过程完成")
            
            return {
                "success": all(result["status"] == "success" for result in state["execution_results"])
            }
        except Exception as e:
            logger.error(f"过程完成处理失败: {e}")
            return {
                "error": str(e),
                "error_type": "finalization_error",
                "success": False
            }
    
    def generate_profiles(self, selected_table: Optional[str] = None) -> Dict[str, Any]:
        """
        生成银行客户画像
        
        Args:
            selected_table: 可选的表名，如果不提供则使用默认表
            
        Returns:
            画像生成结果
        """
        try:
            # 初始化状态
            state = default_profile_state()
            
            # 如果指定了表名，则更新状态
            if selected_table:
                state["selected_table"] = selected_table
            
            # 运行工作流
            result = self.app.invoke(state)
            
            #logger.info(f"画像生成完成，结果: {result}")
            
            # 处理结果
            profiles = []
            for sql_info in result["generated_sqls"]:
                profiles.append({
                    "profile_type": sql_info["profile_type"],
                    "description": sql_info["description"],
                    "segments": sql_info.get("segments", []),
                    "sql": sql_info["sql"],
                    "status": sql_info["status"],
                    "output_table": sql_info["sql"].split("CREATE TABLE IF NOT EXISTS")[1].split("AS")[0].strip()
                })
            
            return {
                "success": result["success"],
                "profiles": profiles,
                "execution_results": result["execution_results"],
                "error": result.get("error")
            }
        except Exception as e:
            logger.error(f"生成画像失败: {e}")
            return {
                "success": False,
                "error": str(e),
                "profiles": [],
                "execution_results": []
            }

# 测试代码
if __name__ == "__main__":
    try:
        # 创建画像处理器实例
        processor = BankProfileProcessor()
        
        # 生成画像
        result = processor.generate_profiles()
        
        #print(f"画像生成结果: {result}")
    except Exception as e:
        print(f"测试失败: {e}")
        traceback.print_exc()