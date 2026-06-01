package com.hmdp.service;

import com.baomidou.mybatisplus.extension.service.IService;
import com.hmdp.dto.LoginFormDTO;
import com.hmdp.dto.Result;
import com.hmdp.entity.User;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpSession;

/**
 * <p>
 *  服务类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
public interface IUserService extends IService<User> {

    /**
     * 发送手机验证码
     * @param phone
     * @param session
     */
    Result sendCode(String phone, HttpSession session);

    /**
     * session登录功能
     */
    /*Result login(LoginFormDTO loginForm, HttpSession session);*/

    /**
     * redis登录功能
     * @param loginForm 登录参数，包含手机号、验证码；或者手机号、密码
     * @return
     */
    Result login(LoginFormDTO loginForm);

    /**
     * 登出功能
     * @return
     */
    Result logout(HttpServletRequest request);

    Result sign();

    Result signCount();
}
