import mysql.connector
from dotenv import load_dotenv
import os

# 加载环境变量
load_dotenv()

# 连接数据库
try:
    conn = mysql.connector.connect(
        host=os.getenv('DB_HOST'),
        user=os.getenv('DB_USER'),
        password=os.getenv('DB_PASSWORD'),
        database=os.getenv('DB_NAME')
    )
    
    cursor = conn.cursor()
    
    # 检查源表结构
    print('源表 customer_channel_preference 结构:')
    cursor.execute('DESCRIBE customer_channel_preference')
    for row in cursor:
        print(row)
    
    # 检查生成的画像表结构
    tables = [
        'profile_mb_trans_rate_segment',
        'profile_counter_trans_rate_segment',
        'profile_channel_active_score_segment'
    ]
    
    for table in tables:
        print(f'\n画像表 {table} 结构:')
        cursor.execute(f'DESCRIBE {table}')
        for row in cursor:
            print(row)
    
    cursor.close()
    conn.close()
    
except Exception as e:
    print(f'数据库连接或查询失败: {str(e)}')
