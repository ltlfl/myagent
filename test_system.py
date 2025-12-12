#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
测试修改后的AutoGen多智能体系统
"""

from test_autogen_multi_agent import IntegratedMultiAgentSystem

def test_multi_agent_system():
    """测试多智能体系统"""
    print("初始化多智能体系统...")
    system = IntegratedMultiAgentSystem()
    
    # 测试查询
    test_query = "调用多智能体查询客户理财产品"
    print(f"\n发送测试查询: {test_query}")
    
    result = system.process_query(test_query)
    
    print(f"\n查询结果: {result}")
    
    # 打印对话历史，查看哪些智能体参与了对话
    print("\n\n对话历史:")
    for msg in result.get('chat_history', []):
        print(f"[{msg.get('name', 'unknown')}] {msg.get('content', '')}")

if __name__ == "__main__":
    test_multi_agent_system()
