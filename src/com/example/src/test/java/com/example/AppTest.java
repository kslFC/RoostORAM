package com.example;

import junit.framework.Test;
import junit.framework.TestCase;
import junit.framework.TestSuite;

/**
 * Maven archetype由来の最小テスト。
 * 現在のORAM実験ロジックはここでは検証せず、テスト環境の疎通確認だけを行う。
 */
public class AppTest
    extends TestCase
{
    /**
     * JUnit 3形式のテストケース名を親クラスへ渡す。
     *
     * @param testName name of the test case
     */
    public AppTest( String testName )
    {
        super( testName );
    }

    /**
     * このクラスのテストメソッドをまとめた TestSuite を返す。
     */
    public static Test suite()
    {
        return new TestSuite( AppTest.class );
    }

    /**
     * 常に成功するプレースホルダテスト。
     */
    public void testApp()
    {
        assertTrue( true );
    }
}
