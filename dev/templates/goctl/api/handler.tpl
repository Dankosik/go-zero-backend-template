// Code scaffolded by goctl. Safe to edit.
// goctl {{.version}}

package {{.PkgName}}

import (
 "net/http"

 "{{.projectPkg}}/internal/platform/web"
 {{.ImportPackages}}

 "github.com/zeromicro/go-zero/rest/httpx"
)

func {{.HandlerName}}(svcCtx *svc.ServiceContext) http.HandlerFunc {
 return func(w http.ResponseWriter, r *http.Request) {
  {{if .HasRequest}}var req types.{{.RequestType}}
  if !web.Decode(w,r,svcCtx.Config.MaxBytes,&req){return}
  {{end}}
  l := {{.LogicName}}.New{{.LogicType}}(r.Context(), svcCtx)
  {{if .HasResp}}resp, {{end}}err := l.{{.Call}}({{if .HasRequest}}&req{{end}})
  if err != nil {
   code:=http.StatusInternalServerError
   if problem,ok:=err.(interface{ HTTPStatus() int });ok {code=problem.HTTPStatus()}
   web.Problem(w,code)
   return
  }
  {{if .HasResp}}httpx.OkJsonCtx(r.Context(), w, resp){{else}}httpx.Ok(w){{end}}
 }
}
