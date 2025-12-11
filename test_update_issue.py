import pymysql
import config
import logging
from logger_set import logger

# 设置日志配置
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
DB_CONFIG = config.DATABASE_CONFIG
def test_update_query():
    """测试UPDATE语句为什么影响行数为0"""
    try:
        # 连接数据库
        conn = pymysql.connect(
            host=DB_CONFIG['host'],
            port=DB_CONFIG['port'],
            user=DB_CONFIG['user'],
            password=DB_CONFIG['password'],
            database=DB_CONFIG['database'], 
            charset='utf8mb4',
            cursorclass=pymysql.cursors.DictCursor
        )
        cursor = conn.cursor()
        
        logger.info("=== 开始分析UPDATE语句问题 ===")
        
        # 1. 检查customer_complete_profile表结构
        logger.info("\n1. 检查customer_complete_profile表结构：")
        cursor.execute("DESCRIBE customer_complete_profile")
        for row in cursor.fetchall():
            logger.info(f"  {row['Field']}: {row['Type']} (PK: {row['Key']})")
        
        # 2. 检查customer_complete_profile表数据量
        cursor.execute("SELECT COUNT(*) AS total FROM customer_complete_profile")
        cc_count = cursor.fetchone()['total']
        logger.info(f"\n2. customer_complete_profile表数据量：{cc_count}")
        
        # 3. 检查customer_monthly_deposit_change表结构
        logger.info("\n3. 检查customer_monthly_deposit_change表结构：")
        cursor.execute("DESCRIBE customer_monthly_deposit_change")
        for row in cursor.fetchall():
            logger.info(f"  {row['Field']}: {row['Type']} (PK: {row['Key']})")
        
        # 4. 检查customer_monthly_deposit_change表数据量
        cursor.execute("SELECT COUNT(*) AS total FROM customer_monthly_deposit_change")
        cmd_count = cursor.fetchone()['total']
        logger.info(f"\n4. customer_monthly_deposit_change表数据量：{cmd_count}")
        
        # 5. 检查CUST_NO的对应关系
        logger.info("\n5. 检查CUST_NO的对应关系：")
        
        # 5.1 检查customer_complete_profile中的CUST_NO数量
        cursor.execute("SELECT COUNT(DISTINCT CUST_NO) AS distinct_cust FROM customer_complete_profile")
        cc_distinct = cursor.fetchone()['distinct_cust']
        logger.info(f"   customer_complete_profile中独特CUST_NO数量：{cc_distinct}")
        
        # 5.2 检查customer_monthly_deposit_change中的CUST_NO数量
        cursor.execute("SELECT COUNT(DISTINCT CUST_NO) AS distinct_cust FROM customer_monthly_deposit_change")
        cmd_distinct = cursor.fetchone()['distinct_cust']
        logger.info(f"   customer_monthly_deposit_change中独特CUST_NO数量：{cmd_distinct}")
        
        # 5.3 检查是否有共同的CUST_NO
        cursor.execute("""
            SELECT COUNT(*) AS common_count
            FROM customer_complete_profile cc
            INNER JOIN customer_monthly_deposit_change cmd ON cc.CUST_NO = cmd.CUST_NO
        """)
        common_count = cursor.fetchone()['common_count']
        logger.info(f"   两个表中共同的CUST_NO数量：{common_count}")
        
        # 5.4 查看一些示例数据
        logger.info("\n6. 示例数据：")
        
        # customer_complete_profile示例
        cursor.execute("SELECT * FROM customer_complete_profile LIMIT 3")
        logger.info("   customer_complete_profile示例数据：")
        for row in cursor.fetchall():
            logger.info(f"     {row}")
        
        # customer_monthly_deposit_change示例
        cursor.execute("SELECT * FROM customer_monthly_deposit_change LIMIT 3")
        logger.info("\n   customer_monthly_deposit_change示例数据：")
        for row in cursor.fetchall():
            logger.info(f"     {row}")
        
        # 7. 尝试执行UPDATE语句并查看结果
        logger.info("\n7. 执行UPDATE语句：")
        update_sql = """
            UPDATE customer_complete_profile p 
            JOIN customer_monthly_deposit_change c ON p.CUST_NO = c.CUST_NO 
            SET p.DEPOSIT_AMT_range_segment = 
                CASE 
                    WHEN c.DEPOSIT_AMT IS NULL THEN NULL 
                    WHEN c.DEPOSIT_AMT >= 0 AND c.DEPOSIT_AMT < 50000 THEN '低存款(0-5万)' 
                    WHEN c.DEPOSIT_AMT >= 50000 AND c.DEPOSIT_AMT < 500000 THEN '中等存款(5-50万)' 
                    WHEN c.DEPOSIT_AMT >= 500000 AND c.DEPOSIT_AMT < 2000000 THEN '高存款(50-200万)' 
                    ELSE '超高存款(200万以上)' 
                END;
        """
        
        cursor.execute(update_sql)
        affected_rows = cursor.rowcount
        conn.commit()
        logger.info(f"   UPDATE语句影响行数：{affected_rows}")
        
        # 8. 提供解决方案
        logger.info("\n8. 解决方案分析：")
        if common_count == 0:
            logger.info("   问题：两个表中没有共同的CUST_NO")
            logger.info("   解决方案：检查CUST_NO的格式是否一致，或者确保两个表有相同的CUST_NO")
        elif cc_count == 0:
            logger.info("   问题：customer_complete_profile表为空")
            logger.info("   解决方案：先创建customer_complete_profile表并插入数据")
        else:
            logger.info("   问题：可能是JOIN条件导致的多对一关系问题")
            logger.info("   解决方案：使用子查询获取每个客户的最新或平均存款金额")
            
        # 9. 提供改进的UPDATE语句
        logger.info("\n9. 改进的UPDATE语句：")
        improved_sql = """
            UPDATE customer_complete_profile p 
            JOIN (
                SELECT 
                    CUST_NO,
                    AVG(DEPOSIT_AMT) AS avg_deposit_amt,
                    MAX(DEPOSIT_AMT) AS max_deposit_amt
                FROM customer_monthly_deposit_change 
                GROUP BY CUST_NO
            ) c ON p.CUST_NO = c.CUST_NO 
            SET p.DEPOSIT_AMT_range_segment = 
                CASE 
                    WHEN c.avg_deposit_amt IS NULL THEN NULL 
                    WHEN c.avg_deposit_amt >= 0 AND c.avg_deposit_amt < 50000 THEN '低存款(0-5万)' 
                    WHEN c.avg_deposit_amt >= 50000 AND c.avg_deposit_amt < 500000 THEN '中等存款(5-50万)' 
                    WHEN c.avg_deposit_amt >= 500000 AND c.avg_deposit_amt < 2000000 THEN '高存款(50-200万)' 
                    ELSE '超高存款(200万以上)' 
                END;
        """
        logger.info(f"   {improved_sql}")
        
        # 10. 测试改进的UPDATE语句
        logger.info("\n10. 测试改进的UPDATE语句：")
        cursor.execute(improved_sql)
        affected_rows_improved = cursor.rowcount
        conn.commit()
        logger.info(f"   改进后的UPDATE语句影响行数：{affected_rows_improved}")
        
    except Exception as e:
        logger.error(f"错误：{e}")
    finally:
        # 关闭连接
        if 'cursor' in locals():
            cursor.close()
        if 'conn' in locals():
            conn.close()
        logger.info("\n=== 分析结束 ===")

if __name__ == "__main__":
    test_update_query()