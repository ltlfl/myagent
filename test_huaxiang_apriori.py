#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
测试优化后的huaxiang_Apriori.py代码
"""

import sys
import os
import logging

# 添加项目根目录到Python路径
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def test_huaxiang_apriori():
    """测试My_Apriori_ProcessorLangGraph类"""
    try:
        from text2sql_module.huaxiang_Apriori import My_Apriori_ProcessorLangGraph
        
        # 创建处理器实例
        processor = My_Apriori_ProcessorLangGraph()
        logger.info("成功创建My_Apriori_ProcessorLangGraph实例")
        
        # 测试初始化
        assert processor is not None
        logger.info("初始化测试通过")
        
        # 测试方法存在性
        assert hasattr(processor, 'process_query')
        assert hasattr(processor, '_get_data_node')
        assert hasattr(processor, '_retry_with_error_analysis')
        assert hasattr(processor, '_Apriori_Algorithm_node')
        logger.info("方法存在性测试通过")
        
        # 测试是否已移除不需要的方法和字段
        assert not hasattr(processor, '_should_retry_after_error')
        logger.info("已移除不需要的方法测试通过")
        answer=processor.process_query("分析客户年龄和存款的关系")
        print(answer)
        
        logger.info("所有基本测试通过！")
        return True
        
    except ImportError as e:
        logger.error(f"导入错误: {e}")
        return False
    except AssertionError as e:
        logger.error(f"断言错误: {e}")
        return False
    except Exception as e:
        logger.error(f"测试过程中发生错误: {e}")
        return False

if __name__ == "__main__":
    logger.info("开始测试优化后的huaxiang_Apriori.py代码...")
    success = test_huaxiang_apriori()
    
    if success:
        logger.info("测试成功！优化后的代码可以正常工作。")
    else:
        logger.error("测试失败！请检查代码。")
    
    sys.exit(0 if success else 1)
