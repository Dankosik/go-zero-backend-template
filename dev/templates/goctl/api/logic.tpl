// Code scaffolded by goctl. Safe to edit.
// goctl {{.version}}

package {{.pkgName}}

import (
 "errors"
 {{.imports}}
)

type {{.logic}} struct {
 logx.Logger
 ctx context.Context
 svcCtx *svc.ServiceContext
}

func New{{.logic}}(ctx context.Context, svcCtx *svc.ServiceContext) *{{.logic}} {
 return &{{.logic}}{Logger:logx.WithContext(ctx),ctx:ctx,svcCtx:svcCtx}
}

func (l *{{.logic}}) {{.function}}({{.request}}) {{.responseType}} {
 return {{if eq .returnString "return"}}nil,{{end}}errors.New("operation not implemented")
}
