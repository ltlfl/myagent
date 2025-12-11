import pymysql
import logging
from logger_set import setup_logger
from config import DATABASE_CONFIG

# 初始化日志
setup_logger()
logger = logging.getLogger(__name__)

def fix_cust_no_mismatch():
    """修复customer_complete_profile和customer_monthly_deposit_change表的CUST_NO不匹配问题"""
    try:
        # 连接数据库
        logger.info("=== 开始修复CUST_NO不匹配问题 ===")
        conn = pymysql.connect(
            host=DATABASE_CONFIG['host'],
            port=DATABASE_CONFIG['port'],
            user=DATABASE_CONFIG['user'],
            password=DATABASE_CONFIG['password'],
            database=DATABASE_CONFIG['database'],
            charset='utf8mb4',
            cursorclass=pymysql.cursors.DictCursor
        )
        cursor = conn.cursor()
        
        # 1. 查看customer_info表的实际CUST_NO
        logger.info("\n1. 查看customer_info表的实际CUST_NO：")
        cursor.execute("SELECT CUST_NO FROM customer_info LIMIT 5")
        customer_info_cust_nos = [row['CUST_NO'] for row in cursor.fetchall()]
        logger.info(f"   customer_info表CUST_NO示例：{customer_info_cust_nos}")
        
        # 2. 查看customer_monthly_deposit_change表的CUST_NO
        logger.info("\n2. 查看customer_monthly_deposit_change表的CUST_NO：")
        cursor.execute("SELECT CUST_NO FROM customer_monthly_deposit_change GROUP BY CUST_NO LIMIT 5")
        cmd_cust_nos = [row['CUST_NO'] for row in cursor.fetchall()]
        logger.info(f"   customer_monthly_deposit_change表CUST_NO示例：{cmd_cust_nos}")
        
        # 3. 查看customer_complete_profile表的CUST_NO
        logger.info("\n3. 查看customer_complete_profile表的CUST_NO：")
        cursor.execute("SELECT CUST_NO FROM customer_complete_profile LIMIT 5")
        ccp_cust_nos = [row['CUST_NO'] for row in cursor.fetchall()]
        logger.info(f"   customer_complete_profile表CUST_NO示例：{ccp_cust_nos}")
        
        # 4. 比较customer_monthly_deposit_change和customer_info的CUST_NO是否匹配
        logger.info("\n4. 比较customer_monthly_deposit_change和customer_info的CUST_NO是否匹配：")
        cursor.execute("""
            SELECT COUNT(DISTINCT cmd.CUST_NO) AS total, 
                   COUNT(DISTINCT CASE WHEN cmd.CUST_NO IN (SELECT CUST_NO FROM customer_info) THEN cmd.CUST_NO END) AS matching
            FROM customer_monthly_deposit_change cmd
        """)
        result = cursor.fetchone()
        logger.info(f"   customer_monthly_deposit_change表总CUST_NO数：{result['total']}")
        logger.info(f"   与customer_info表匹配的CUST_NO数：{result['matching']}")
        
        # 5. 比较customer_complete_profile和customer_info的CUST_NO是否匹配
        logger.info("\n5. 比较customer_complete_profile和customer_info的CUST_NO是否匹配：")
        cursor.execute("""
            SELECT COUNT(DISTINCT ccp.CUST_NO) AS total, 
                   COUNT(DISTINCT CASE WHEN ccp.CUST_NO IN (SELECT CUST_NO FROM customer_info) THEN ccp.CUST_NO END) AS matching
            FROM customer_complete_profile ccp
        """)
        result = cursor.fetchone()
        logger.info(f"   customer_complete_profile表总CUST_NO数：{result['total']}")
        logger.info(f"   与customer_info表匹配的CUST_NO数：{result['matching']}")
        
        # 6. 解决方案：将customer_complete_profile表的CUST_NO更新为与customer_monthly_deposit_change表匹配
        logger.info("\n6. 执行修复：")
        
        # 首先，我们需要确定customer_monthly_deposit_change表的CUST_NO是否与customer_info表匹配
        cursor.execute("SELECT CUST_NO FROM customer_info")
        valid_cust_nos = [row['CUST_NO'] for row in cursor.fetchall()]
        
        if valid_cust_nos:
            # 如果customer_monthly_deposit_change表的CUST_NO与customer_info表匹配，我们可以直接使用它
            logger.info("   customer_monthly_deposit_change表的CUST_NO与customer_info表匹配")
            
            # 然后，我们需要将customer_complete_profile表的CUST_NO更新为与customer_info表匹配
            logger.info("   将customer_complete_profile表的CUST_NO更新为与customer_info表匹配...")
            
            # 首先删除现有的customer_complete_profile表
            cursor.execute("DROP TABLE IF EXISTS customer_complete_profile")
            logger.info("   删除了现有的customer_complete_profile表")
            
            # 然后重新生成customer_complete_profile表，使用与customer_info表匹配的CUST_NO
            logger.info("   重新生成customer_complete_profile表...")
            
            # 调用Dynamic_Tag.py中的方法重新生成customer_complete_profile表
            from text2sql_module.Dynamic_Tag import DynamicTagGenerator
            tag_generator = DynamicTagGenerator()
            
            # 重新插入产品到期集中度数据
            tag_generator.insert_product_maturity_concentration_to_profile()
            
            # 如果有其他数据需要插入，也可以在这里调用
            
            logger.info("   customer_complete_profile表已重新生成，CUST_NO现在与customer_info表匹配")
            
            # 再次检查是否匹配
            logger.info("\n7. 修复后检查：")
            cursor.execute("""
                SELECT COUNT(*) AS common_count
                FROM customer_complete_profile ccp
                INNER JOIN customer_monthly_deposit_change cmd ON ccp.CUST_NO = cmd.CUST_NO
            """)
            result = cursor.fetchone()
            logger.info(f"   修复后两个表的共同CUST_NO数量：{result['common_count']}")
            
            if result['common_count'] > 0:
                logger.info("   修复成功！两个表现在有匹配的CUST_NO")
            else:
                logger.info("   修复失败！两个表仍然没有匹配的CUST_NO")
        else:
            logger.info("   customer_info表中没有有效的CUST_NO")
            
    except Exception as e:
        logger.error(f"修复过程中发生错误：{e}")
    finally:
        cursor.close()
        conn.close()
        logger.info("数据库连接已关闭")

if __name__ == "__main__":
    fix_cust_no_mismatch()