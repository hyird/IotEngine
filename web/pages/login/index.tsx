import { Button, FieldError, Form, InputGroup, Label, Spinner, TextField } from '@heroui/react';
import { ArrowRight, Eye, EyeOff, LockKeyhole, UserRound } from 'lucide-react';
import { useEffect, useState } from 'react';
import { useLocation, useNavigate } from 'react-router-dom';
import { Brand } from '@/components/brand';
import { ThemeMenu } from '@/components/theme_menu';
import { DEFAULT_MANAGEMENT_PATH } from '@/routes/navigation';
import { useAuthStore } from '@/store/auth_store';
import { useLogin } from './login.service';

/** 静态接入拓扑，不依赖设备数据或网络。 */
function Topology() {
    return (
        <svg
            aria-hidden="true"
            viewBox="0 0 480 300"
            className="w-full text-accent-foreground"
            fill="none"
            stroke="currentColor"
            strokeLinejoin="round"
        >
            <g strokeOpacity="0.24" strokeDasharray="4 5">
                <path d="M10 137 240 12l230 125-230 125z M10 165l230 125 230-125 M10 109l230 125 230-125 M240 12v278" />
            </g>
            <g strokeWidth="1.6">
                <path d="m62 151 94-50 84 45 85-45 94 50 M240 146v78 M155 101V67m170 34V67" />
                {[
                    [62, 151],
                    [155, 67],
                    [325, 67],
                    [419, 151],
                    [240, 224],
                ].map(([x, y]) => (
                    <g key={x} transform={`translate(${x} ${y})`} className="fill-accent">
                        <path d="M-30 0 0-16 30 0v21L0 37l-30-16Z" />
                        <path d="M-30 0 0 16 30 0M0 16v21" />
                        <path d="M-17 0 0-9 17 0 0 9Z" fill="currentColor" fillOpacity=".25" />
                    </g>
                ))}
                {[0, -17, -34].map((offset) => (
                    <g
                        key={offset}
                        transform={`translate(240 ${144 + offset})`}
                        className="fill-accent"
                    >
                        <path d="M-58 0 0-31 58 0v15L0 46l-58-31Z" />
                        <path d="M-58 0 0 31 58 0M0 31v15" />
                        <path d="m12 32 18-10m6-3 7-4" strokeWidth="3" />
                    </g>
                ))}
                <path d="m214 110 26-14 26 14-26 14z" fill="currentColor" />
            </g>
        </svg>
    );
}

export default function LoginPage() {
    const navigate = useNavigate();
    const location = useLocation();
    const token = useAuthStore((state) => state.token);
    const [visible, setVisible] = useState(false);
    const login = useLogin();
    useEffect(() => {
        if (token && !login.isPending)
            navigate(location.state?.from?.pathname || DEFAULT_MANAGEMENT_PATH, { replace: true });
    }, [token, login.isPending, location.state, navigate]);
    return (
        <main className="grid min-h-dvh place-items-center bg-background p-4 sm:p-8">
            <div className="grid w-full max-w-md overflow-hidden rounded-2xl border border-separator bg-surface shadow-surface lg:max-w-5xl lg:grid-cols-2">
                <section className="hidden flex-col justify-between gap-10 bg-accent px-12 py-14 text-accent-foreground lg:flex">
                    <div>
                        <p className="mb-6 font-mono text-xs tracking-[0.18em]">IOT ENGINE</p>
                        <h1 className="text-3xl font-semibold leading-tight">设备运营控制台</h1>
                        <p className="mt-3 text-sm leading-6 text-accent-foreground/90">
                            管理通信链路、边缘节点和设备数据。
                        </p>
                    </div>
                    <Topology />
                    <p className="flex items-center gap-3 font-mono text-xs tracking-widest">
                        云端 <span className="h-px w-8 bg-current opacity-50" /> 边缘{' '}
                        <span className="h-px w-8 bg-current opacity-50" /> 终端
                    </p>
                </section>
                <section className="flex flex-col gap-12 p-6 sm:p-10 lg:p-12">
                    <div className="flex items-center justify-between gap-3">
                        <Brand />
                        <ThemeMenu />
                    </div>
                    <div className="my-auto">
                        <h2 className="text-2xl font-semibold tracking-tight">欢迎登录</h2>
                        <p className="mb-7 mt-2 text-muted">使用企业账号进入管理平台</p>
                        <Form
                            className="flex flex-col gap-5"
                            onSubmit={(event) => {
                                event.preventDefault();
                                if (login.isPending) return;
                                const data = new FormData(event.currentTarget);
                                login.mutate({
                                    username: String(data.get('username')),
                                    password: String(data.get('password')),
                                });
                            }}
                        >
                            <TextField
                                name="username"
                                isRequired
                                fullWidth
                                validate={(value) => (value.trim() ? null : '请输入用户名')}
                            >
                                <Label>用户名</Label>
                                <InputGroup fullWidth className="h-11">
                                    <InputGroup.Prefix>
                                        <UserRound size={16} />
                                    </InputGroup.Prefix>
                                    <InputGroup.Input
                                        type="text"
                                        autoComplete="username"
                                        inputMode="text"
                                        autoCapitalize="none"
                                        autoCorrect="off"
                                        spellCheck={false}
                                        enterKeyHint="next"
                                        placeholder="请输入用户名"
                                    />
                                </InputGroup>
                                <FieldError />
                            </TextField>
                            <TextField
                                name="password"
                                type={visible ? 'text' : 'password'}
                                isRequired
                                fullWidth
                            >
                                <Label>密码</Label>
                                <InputGroup fullWidth className="h-11">
                                    <InputGroup.Prefix>
                                        <LockKeyhole size={16} />
                                    </InputGroup.Prefix>
                                    <InputGroup.Input
                                        autoComplete="current-password"
                                        autoCapitalize="none"
                                        spellCheck={false}
                                        enterKeyHint="done"
                                        placeholder="请输入密码"
                                    />
                                    <InputGroup.Suffix>
                                        <Button
                                            type="button"
                                            isIconOnly
                                            size="sm"
                                            variant="ghost"
                                            aria-label={visible ? '隐藏密码' : '显示密码'}
                                            onPress={() => setVisible((value) => !value)}
                                        >
                                            {visible ? <EyeOff size={16} /> : <Eye size={16} />}
                                        </Button>
                                    </InputGroup.Suffix>
                                </InputGroup>
                                <FieldError />
                            </TextField>
                            <Button
                                className="mt-2 h-11 rounded-lg"
                                type="submit"
                                fullWidth
                                isPending={login.isPending}
                            >
                                登录系统{' '}
                                {login.isPending ? (
                                    <Spinner size="sm" color="current" />
                                ) : (
                                    <ArrowRight size={16} />
                                )}
                            </Button>
                        </Form>
                    </div>
                    <p className="text-xs leading-5 text-muted">请勿在公共设备上保存登录信息。</p>
                </section>
            </div>
        </main>
    );
}
