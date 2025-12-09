"""动态标签：计算"沉默天数""月均余额降幅""产品到期集中度"等时序标签，
其中"沉默天数"表示客户最近一次交易距今的天数（每天6：00更新一次），
"月均余额降幅"表示客户月均余额的降幅（每月1号6：00更新一次），
"产品到期集中度"表示客户在到期产品中的占比"""


"""
Text2SQL模块 - 基于LangGraph实现的自然语言转SQL处理器
保持与原始Text2SQLProcessor相同的功能接口
"""
from ast import main
import os
import sys
import json
import logging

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

from typing import Dict, List, Any, Optional
from langchain_community.utilities import SQLDatabase


from prompt.prompts_manager import prompts_manager
from typing import TypedDict, Union

# 配置日志 - 使用统一的日志模块
from logger_set import get_logger
logger = get_logger(__name__)


class Text2SQLState(TypedDict):
    Silent_Days: str           #沉默天数
    Mon_avg_balance_decline: str          #月均余额降幅
    Product_Maturity_Concentration: str          #产品到期集中度

class Dynamic_Tag_Processor:
    """动态标签处理器,sql语句直接写死，只需要定时执行写死的sql语句就行"""
    
    def __init__(self, db_uri: Optional[str] = None, model_name: str = "qwen-plus"):
        """
        初始化动态标签处理器
        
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
    
        
        logger.info(f"动态标签处理器初始化完成，模型: {model_name}")
    
    def _init_database(self):
        """初始化数据库连接"""
        try:
            self.db = SQLDatabase.from_uri(self.db_uri)
            logger.info("数据库连接初始化成功")
        except Exception as e:
            logger.error(f"数据库连接初始化失败: {e}")
            raise
    
    def _execute_sql_node(self, state: Dict[str, Any]) -> Dict[str, Any]:
        """执行SQL语句节点"""
        try:
            # 根据需要执行的SQL类型获取相应的SQL语句
            sql_type = state.get("sql_type")
            if sql_type == "silent_days":
                sql = self._get_silent_days_sql()
            elif sql_type == "mon_avg_balance_decline":
                sql = self._get_mon_avg_balance_decline_sql()
            elif sql_type == "product_maturity_concentration":
                sql = self._get_product_maturity_concentration_sql()
            else:
                raise ValueError(f"未知的SQL类型: {sql_type}")
            
            result = self.db.run(sql)
            state["result"] = result
            state["success"] = True
            logger.info(f"SQL执行成功（类型: {sql_type}）")
        except Exception as e:
            logger.error(f"SQL执行失败: {e}")
            state["success"] = False
            state["error"] = str(e)
        return state
    
    def _get_silent_days_sql(self) -> str:
        """获取计算沉默天数的SQL语句
        沉默天数：客户最近一次交易距今的天数（每天6：00更新一次）
        """
        sql = """
        SELECT 
            CUST_NO, 
            DATEDIFF(CURDATE(), MAX(STR_TO_DATE(TRANS_DT, '%Y%m%d'))) AS Silent_Days
        FROM 
            customer_transaction
        GROUP BY 
            CUST_NO
        """
        return sql
    
    def _get_mon_avg_balance_decline_sql(self) -> str:
        """获取计算月均余额降幅的SQL语句
        月均余额降幅：客户月均余额的降幅（每月1号6：00更新一次）
        """
        sql = """
        WITH MonthlyBalances AS (
            SELECT 
                CUST_NO, 
                MONTH(STR_TO_DATE(MONTH, '%Y/%m')) AS month_num,
                AVG(DEPOSIT_AMT) AS avg_balance
            FROM 
                customer_monthly_deposit_change
            GROUP BY 
                CUST_NO, MONTH
        ),
        PreviousBalances AS (
            SELECT 
                CUST_NO,
                month_num,
                avg_balance,
                LAG(avg_balance) OVER (PARTITION BY CUST_NO ORDER BY month_num) AS prev_avg_balance
            FROM 
                MonthlyBalances
        )
        SELECT 
            CUST_NO,
            month_num AS current_month,
            avg_balance AS current_avg_balance,
            prev_avg_balance,
            CASE 
                WHEN prev_avg_balance IS NULL THEN 0
                WHEN prev_avg_balance = 0 THEN 0
                ELSE ROUND(((prev_avg_balance - avg_balance) / prev_avg_balance) * 100, 2)
            END AS Mon_avg_balance_decline
        FROM 
            PreviousBalances
        WHERE 
            prev_avg_balance IS NOT NULL
        """
        return sql
    
    def _get_product_maturity_concentration_sql(self) -> str:
        """获取计算产品到期集中度的SQL语句
        产品到期集中度：综合考虑到期时间远近、到期笔数绝对值和占比的加权评分（每月1号6：00更新一次）
        计算方法：
        1. 时间权重：到期时间越近权重越高
           - 30天内到期：权重4
           - 60天内到期：权重3
           - 90天内到期：权重2
           - 180天内到期：权重1
        2. 到期笔数分析：考虑各时间段到期笔数和占比
        3. 综合评分：时间加权分数 + 到期笔数占比加权
        根据综合评分划分等级：高集中度、中集中度、低集中度
        """
        sql = """
        SELECT 
            CUST_NO,
            TOTAL_PRODUCT_COUNT,
            EXPIRING_PRODUCT_COUNT,
            -- 到期笔数占总产品比例
            CASE 
                WHEN TOTAL_PRODUCT_COUNT = 0 THEN 0
                ELSE ROUND((EXPIRING_PRODUCT_COUNT / TOTAL_PRODUCT_COUNT) * 100, 2)
            END AS expiring_ratio,
            -- 各时间段到期笔数详细信息
            EXPIRY_30_DAYS AS days30_count,
            EXPIRY_60_DAYS AS days60_count,
            EXPIRY_90_DAYS AS days90_count,
            EXPIRY_180_DAYS AS days180_count,
            -- 各时间段到期笔数占比
            CASE WHEN TOTAL_PRODUCT_COUNT = 0 THEN 0 ELSE ROUND((EXPIRY_30_DAYS / TOTAL_PRODUCT_COUNT) * 100, 2) END AS days30_ratio,
            CASE WHEN TOTAL_PRODUCT_COUNT = 0 THEN 0 ELSE ROUND((EXPIRY_60_DAYS / TOTAL_PRODUCT_COUNT) * 100, 2) END AS days60_ratio,
            CASE WHEN TOTAL_PRODUCT_COUNT = 0 THEN 0 ELSE ROUND((EXPIRY_90_DAYS / TOTAL_PRODUCT_COUNT) * 100, 2) END AS days90_ratio,
            CASE WHEN TOTAL_PRODUCT_COUNT = 0 THEN 0 ELSE ROUND((EXPIRY_180_DAYS / TOTAL_PRODUCT_COUNT) * 100, 2) END AS days180_ratio,
            -- 时间加权分数（突出到期时间远近的影响）
            (EXPIRY_30_DAYS * 4 + EXPIRY_60_DAYS * 3 + EXPIRY_90_DAYS * 2 + EXPIRY_180_DAYS * 1) AS time_weighted_score,
            -- 笔数加权分数（突出到期笔数绝对值的影响）
            (EXPIRY_30_DAYS * 2 + EXPIRY_60_DAYS + EXPIRY_90_DAYS + EXPIRY_180_DAYS) AS count_weighted_score,
            -- 综合集中度评分（0-100分）
            CASE 
                WHEN TOTAL_PRODUCT_COUNT = 0 THEN 0
                ELSE ROUND(
                    -- 时间加权部分（60%权重）
                    (EXPIRY_30_DAYS * 4 + EXPIRY_60_DAYS * 3 + EXPIRY_90_DAYS * 2 + EXPIRY_180_DAYS * 1) / (TOTAL_PRODUCT_COUNT * 4) * 60 + 
                    -- 到期笔数占比部分（40%权重）
                    (EXPIRING_PRODUCT_COUNT / TOTAL_PRODUCT_COUNT) * 40,
                    2
                )
            END AS comprehensive_concentration,
            -- 划分集中度等级
            CASE 
                WHEN TOTAL_PRODUCT_COUNT = 0 THEN '无产品'
                -- 高集中度：综合评分>70分 或 30天内到期笔数占比>50% 或 到期笔数占比>80%
                WHEN (comprehensive_concentration > 70) 
                     OR (days30_ratio > 50) 
                     OR (expiring_ratio > 80) THEN '高集中度'
                -- 中集中度：综合评分30-70分 或 到期笔数占比30-80%
                WHEN (comprehensive_concentration BETWEEN 30 AND 70) 
                     OR (expiring_ratio BETWEEN 30 AND 80) THEN '中集中度'
                -- 低集中度：综合评分<30分 且 到期笔数占比<30%
                ELSE '低集中度'
            END AS concentration_level
        FROM (
            SELECT 
                *, 
                -- 预计算综合集中度用于等级划分
                CASE 
                    WHEN TOTAL_PRODUCT_COUNT = 0 THEN 0
                    ELSE 
                        (EXPIRY_30_DAYS * 4 + EXPIRY_60_DAYS * 3 + EXPIRY_90_DAYS * 2 + EXPIRY_180_DAYS * 1) / (TOTAL_PRODUCT_COUNT * 4) * 60 + 
                        (EXPIRING_PRODUCT_COUNT / TOTAL_PRODUCT_COUNT) * 40
                END AS comprehensive_concentration,
                -- 预计算各时间段到期笔数占比
                CASE WHEN TOTAL_PRODUCT_COUNT = 0 THEN 0 ELSE (EXPIRY_30_DAYS / TOTAL_PRODUCT_COUNT) * 100 END AS days30_ratio,
                CASE WHEN TOTAL_PRODUCT_COUNT = 0 THEN 0 ELSE (EXPIRING_PRODUCT_COUNT / TOTAL_PRODUCT_COUNT) * 100 END AS expiring_ratio
            FROM product_concentration
        ) AS pre_calculated
        """
        return sql
    
    def calculate_silent_days(self) -> Dict[str, Any]:
        """计算沉默天数
        沉默天数：客户最近一次交易距今的天数（每天6：00更新一次）
        """
        return self._execute_sql_node({"sql_type": "silent_days"})
    
    def _get_add_silent_days_column_sql(self) -> str:
        """获取在客户画像主表中添加沉默天数字段的SQL语句
        """
        return """
        ALTER TABLE customer_complete_profile
        ADD COLUMN Silent_Days INT COMMENT '客户沉默天数';
        """
    
    def _get_insert_silent_days_data_sql(self) -> str:
        """获取将沉默天数数据插入到customer_complete_profile表的SQL语句
        """
        return """
        UPDATE customer_complete_profile ccp
        LEFT JOIN (
            SELECT 
                CUST_NO, 
                DATEDIFF(CURDATE(), MAX(STR_TO_DATE(TRANS_DT, '%Y%m%d'))) AS Silent_Days
            FROM 
                customer_transaction
            GROUP BY 
                CUST_NO
        ) AS sd ON ccp.CUST_NO = sd.CUST_NO
        SET ccp.Silent_Days = sd.Silent_Days;
        """
    
    def insert_silent_days_to_profile(self) -> Dict[str, Any]:
        """将沉默天数标签插入到customer_complete_profile表中
        """
        try:
            # 1. 先检查customer_complete_profile表是否存在，如果不存在则创建
            create_table_sql = self._get_create_profile_table_sql()
            self.db.run(create_table_sql)
            logger.info("已检查并确保customer_complete_profile表存在")
            
            # 2. 检查Silent_Days字段是否存在，如果不存在则添加
            check_column_sql = """
            SELECT COLUMN_NAME FROM information_schema.COLUMNS 
            WHERE TABLE_NAME = 'customer_complete_profile' 
            AND COLUMN_NAME = 'Silent_Days';
            """
            column_exists = self.db.run(check_column_sql)
            
            if not column_exists or len(column_exists) == 0:
                add_column_sql = self._get_add_silent_days_column_sql()
                self.db.run(add_column_sql)
                logger.info("已在customer_complete_profile表中添加Silent_Days字段")
            
            # 3. 执行数据插入/更新操作
            insert_data_sql = self._get_insert_silent_days_data_sql()
            result = self.db.run(insert_data_sql)
            
            logger.info("沉默天数已成功插入到customer_complete_profile表")
            return {
                "success": True,
                "result": result,
                "message": "沉默天数已成功插入到customer_complete_profile表"
            }
        except Exception as e:
            logger.error(f"插入沉默天数失败: {e}")
            return {
                "success": False,
                "error": str(e),
                "message": "插入沉默天数失败"
            }
    
    def calculate_mon_avg_balance_decline(self) -> Dict[str, Any]:
        """计算月均余额降幅
        月均余额降幅：客户月均余额的降幅（每月1号6：00更新一次）
        """
        return self._execute_sql_node({"sql_type": "mon_avg_balance_decline"})
    
    def calculate_product_maturity_concentration(self) -> Dict[str, Any]:
        """计算产品到期集中度
        产品到期集中度：客户在到期产品中的占比（每月1号6：00更新一次）
        """
        return self._execute_sql_node({"sql_type": "product_maturity_concentration"})
    
    def _get_create_profile_table_sql(self) -> str:
        """获取创建客户画像主表的SQL语句
        只创建必要的CUST_NO字段，避免字段写死导致的维护问题
        """
        return """
        CREATE TABLE IF NOT EXISTS customer_complete_profile (
            CUST_NO VARCHAR(20) NOT NULL COMMENT '客户号',
            PRIMARY KEY (CUST_NO)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT '客户综合画像表';
        """
    
    def _get_add_concentration_column_sql(self) -> str:
        """获取在客户画像主表中添加产品到期集中度字段的SQL语句
        """
        return """
        ALTER TABLE customer_complete_profile
        ADD COLUMN PRODUCT_MATURITY_CONCENTRATION VARCHAR(20) COMMENT '产品到期集中度等级';
        """
    
    def _get_insert_concentration_data_sql(self) -> str:
        """获取将产品到期集中度数据插入到customer_complete_profile表的SQL语句
        """
        return """
        UPDATE customer_complete_profile ccp
        LEFT JOIN (
            SELECT 
                CUST_NO,
                CASE 
                    WHEN TOTAL_PRODUCT_COUNT = 0 THEN '无产品'
                    -- 高集中度：综合评分>70分 或 30天内到期笔数占比>50% 或 到期笔数占比>80%
                    WHEN (comprehensive_concentration > 70) 
                         OR (days30_ratio > 50) 
                         OR (expiring_ratio > 80) THEN '高集中度'
                    -- 中集中度：综合评分30-70分 或 到期笔数占比30-80%
                    WHEN (comprehensive_concentration BETWEEN 30 AND 70) 
                         OR (expiring_ratio BETWEEN 30 AND 80) THEN '中集中度'
                    -- 低集中度：综合评分<30分 且 到期笔数占比<30%
                    ELSE '低集中度'
                END AS concentration_level
            FROM (
                SELECT 
                    *,
                    -- 预计算综合集中度用于等级划分
                    CASE 
                        WHEN TOTAL_PRODUCT_COUNT = 0 THEN 0
                        ELSE 
                            (EXPIRY_30_DAYS * 4 + EXPIRY_60_DAYS * 3 + EXPIRY_90_DAYS * 2 + EXPIRY_180_DAYS * 1) / (TOTAL_PRODUCT_COUNT * 4) * 60 + 
                            (EXPIRING_PRODUCT_COUNT / TOTAL_PRODUCT_COUNT) * 40
                    END AS comprehensive_concentration,
                    -- 预计算各时间段到期笔数占比
                    CASE WHEN TOTAL_PRODUCT_COUNT = 0 THEN 0 ELSE (EXPIRY_30_DAYS / TOTAL_PRODUCT_COUNT) * 100 END AS days30_ratio,
                    CASE WHEN TOTAL_PRODUCT_COUNT = 0 THEN 0 ELSE (EXPIRING_PRODUCT_COUNT / TOTAL_PRODUCT_COUNT) * 100 END AS expiring_ratio
                FROM product_concentration
            ) AS pre_calculated
        ) AS pc ON ccp.CUST_NO = pc.CUST_NO
        SET ccp.PRODUCT_MATURITY_CONCENTRATION = IF(pc.CUST_NO IS NULL, '无产品', pc.concentration_level);
        """
    
    def insert_product_maturity_concentration_to_profile(self) -> Dict[str, Any]:
        """将产品到期集中度标签插入到customer_complete_profile表中
        """
        try:
            # 1. 先检查customer_complete_profile表是否存在，如果不存在则创建
            create_table_sql = self._get_create_profile_table_sql()
            self.db.run(create_table_sql)
            logger.info("已检查并确保customer_complete_profile表存在")
            
            # 2. 检查PRODUCT_MATURITY_CONCENTRATION字段是否存在，如果不存在则添加
            check_column_sql = """
            SELECT COLUMN_NAME FROM information_schema.COLUMNS 
            WHERE TABLE_NAME = 'customer_complete_profile' 
            AND COLUMN_NAME = 'PRODUCT_MATURITY_CONCENTRATION';
            """
            column_exists = self.db.run(check_column_sql)
            
            if not column_exists or len(column_exists) == 0:
                add_column_sql = self._get_add_concentration_column_sql()
                self.db.run(add_column_sql)
                logger.info("已在customer_complete_profile表中添加PRODUCT_MATURITY_CONCENTRATION字段")
            
            # 3. 执行数据插入/更新操作
            insert_data_sql = self._get_insert_concentration_data_sql()
            result = self.db.run(insert_data_sql)
            
            logger.info("产品到期集中度已成功插入到customer_complete_profile表")
            return {
                "success": True,
                "result": result,
                "message": "产品到期集中度已成功插入到customer_complete_profile表"
            }
        except Exception as e:
            logger.error(f"插入产品到期集中度失败: {e}")
            return {
                "success": False,
                "error": str(e),
                "message": "插入产品到期集中度失败"
            }
    
    def Schedule_SQL_execution(self, sql_type: str) -> Dict[str, Any]:
        """
        调度执行SQL语句并返回结果
        
        Args:
            sql_type: 要执行的SQL类型（silent_days, mon_avg_balance_decline, product_maturity_concentration）

        Returns:
            包含执行结果的字典
        """
        return self._execute_sql_node({"sql_type": sql_type})


if __name__ == "__main__":
    # 初始化动态标签处理器
    dynamic_tag_processor = Dynamic_Tag_Processor()
    
    # 测试计算沉默天数
    print("=== 测试计算沉默天数 ===")
    silent_days_result = dynamic_tag_processor.calculate_silent_days()
    if silent_days_result["success"]:
        print(f"沉默天数计算结果: {silent_days_result['result'][:500]}...")  # 只显示前500个字符
    else:
        print(f"沉默天数计算失败: {silent_days_result['error']}")
    
    # 测试计算月均余额降幅
    print("\n=== 测试计算月均余额降幅 ===")
    balance_decline_result = dynamic_tag_processor.calculate_mon_avg_balance_decline()
    if balance_decline_result["success"]:
        print(f"月均余额降幅计算结果: {balance_decline_result['result'][:500]}...")  # 只显示前500个字符
    else:
        print(f"月均余额降幅计算失败: {balance_decline_result['error']}")
    
    # 测试计算产品到期集中度
    print("\n=== 测试计算产品到期集中度 ===")
    concentration_result = dynamic_tag_processor.calculate_product_maturity_concentration()
    if concentration_result["success"]:
        print(f"产品到期集中度计算结果: {concentration_result['result'][:500]}...")
    else:
        print(f"产品到期集中度计算失败: {concentration_result['error']}")
    
    # 测试将产品到期集中度插入到customer_complete_profile表
    print("\n=== 测试将产品到期集中度插入到customer_complete_profile表 ===")
    try:
        insert_result = dynamic_tag_processor.insert_product_maturity_concentration_to_profile()
        if insert_result["success"]:
            print(f"插入成功: {insert_result['message']}")
        else:
            print(f"插入失败: {insert_result['error']}")
    except Exception as e:
        print(f"调用insert_product_maturity_concentration_to_profile方法出错: {e}")
    
    # 测试Schedule_SQL_execution方法
    print("\n=== 测试Schedule_SQL_execution方法 ===")
    try:
        # 测试执行产品到期集中度SQL
        schedule_result = dynamic_tag_processor.Schedule_SQL_execution("product_maturity_concentration")
        if schedule_result["success"]:
            print(f"Schedule_SQL_execution执行成功: {schedule_result['result'][:500]}...")
        else:
            print(f"Schedule_SQL_execution执行失败: {schedule_result['error']}")
    except Exception as e:
        print(f"调用Schedule_SQL_execution方法出错: {e}")
    
    # 测试将沉默天数插入到customer_complete_profile表
    print("\n=== 测试将沉默天数插入到customer_complete_profile表 ===")
    try:
        insert_silent_days_result = dynamic_tag_processor.insert_silent_days_to_profile()
        if insert_silent_days_result["success"]:
            print(f"沉默天数插入成功: {insert_silent_days_result['message']}")
        else:
            print(f"沉默天数插入失败: {insert_silent_days_result['error']}")
    except Exception as e:
        print(f"调用insert_silent_days_to_profile方法出错: {e}")
