#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
测试修改后的Text2SQLProcessorLangGraph
"""
import os
import sys
import logging

# 添加项目根目录到Python路径
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

# 配置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

from text2sql_module.text2sql_processor_langgraph import Text2SQLProcessorLangGraph


def test_text2sql_processor():
    """测试Text2SQLProcessorLangGraph的主要功能"""
    try:
        logger.info("开始测试Text2SQLProcessorLangGraph")
        
        # 创建处理器实例
        processor = Text2SQLProcessorLangGraph()
        logger.info("Text2SQLProcessorLangGraph初始化成功")
        
        # 测试简单查询
        test_question = "查询所有客户的姓名和联系方式"
        logger.info(f"测试查询: {test_question}")
        
        # 执行查询
        result = processor.process_query(test_question)
        
        # 打印结果
        logger.info(f"查询结果: {result}")
        
        if result['success']:
            logger.info(f"初始SQL: {result.get('initial_sql')}")
            logger.info(f"优化后的SQL: {result.get('sql_query')}")
            logger.info(f"执行结果: {result.get('execution_result')}")
            logger.info(f"解释: {result.get('explanation')}")
            logger.info("测试成功!")
        else:
            logger.error(f"测试失败: {result.get('error')}")
            logger.error(f"生成的SQL: {result.get('sql_query')}")
            
        return result
        
    except Exception as e:
        logger.error(f"测试过程中发生错误: {e}", exc_info=True)
        return {'success': False, 'error': str(e)}


if __name__ == "__main__":
    test_text2sql_processor()
