//! Procedural macros for `actor-core`, `actors-tokio`, and `glommio-actors`.
//!
//! Provides [`actor_protocol`] (along with path-hygienic re-export entrypoints
//! [`tokio_actor_protocol`] and [`glommio_actor_protocol`]) to turn an `impl`
//! block of typed `#[ask]` and `#[tell]` methods into:
//!
//! - A strongly-typed message enum (`<Actor>Msg` by default).
//! - A complete `Actor` implementation dispatching each variant (including
//!   optional `#[on_start]`, `#[on_restart]`, `#[on_signal]`, `#[on_stop]`,
//!   and `#[sys_status]` lifecycle hooks).
//! - Blanket-implemented client extension traits (`<Actor>Client`,
//!   `<Actor>ClientTimeout`, `<Actor>RegionClient`, and
//!   `<Actor>RegionClientTimeout`) working seamlessly on `LocalRef`,
//!   `LocalRecipient`, `ActorRef`, `Recipient`, `LocalShardRegion`,
//!   `ShardRegion`, and `ClusteredShardRegion`.
//! - An optional atomic-rollback `RemoteCodec<Msg>` (`#[actor_protocol(remote)]`
//!   or `#[actor_protocol(remote = MyCodec)]`) for cluster messaging.

#![forbid(unsafe_code)]

use std::collections::BTreeSet;

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::{format_ident, quote};
use syn::{
    Attribute, FnArg, GenericArgument, Ident, ImplItem, ImplItemFn, ItemImpl, Meta, Pat, Path,
    PathArguments, ReturnType, Token, Type, Visibility,
    parse::{Parse, ParseStream},
    punctuated::Punctuated,
    spanned::Spanned,
};

/// Generates a typed message enum, `Actor` implementation, client extension
/// traits, and optional `RemoteCodec` from an actor `impl` block.
///
/// Defaults the core crate path to `::actor_core` (overridable via `crate = ...`).
#[proc_macro_attribute]
pub fn actor_protocol(attr: TokenStream, item: TokenStream) -> TokenStream {
    expand_actor_protocol(attr.into(), item.into(), quote!(::actor_core))
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Re-export entrypoint used by `actors-tokio` so users do not need a direct
/// `actor-core` dependency in `Cargo.toml`.
#[proc_macro_attribute]
pub fn tokio_actor_protocol(attr: TokenStream, item: TokenStream) -> TokenStream {
    expand_actor_protocol(attr.into(), item.into(), quote!(::actors_tokio::core))
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Re-export entrypoint used by `glommio-actors` so users do not need a direct
/// `actor-core` dependency in `Cargo.toml`.
#[proc_macro_attribute]
pub fn glommio_actor_protocol(attr: TokenStream, item: TokenStream) -> TokenStream {
    expand_actor_protocol(attr.into(), item.into(), quote!(::glommio_actors::core))
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

struct ProtocolArgs {
    vis: Option<Visibility>,
    msg: Option<Ident>,
    client: Option<Ident>,
    region: Option<Ident>,
    error: Option<Type>,
    local: bool,
    remote: Option<Option<Ident>>,
    derives: Vec<Path>,
    krate: Option<Path>,
}

impl Parse for ProtocolArgs {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let mut args = Self {
            vis: None,
            msg: None,
            client: None,
            region: None,
            error: None,
            local: false,
            remote: None,
            derives: Vec::new(),
            krate: None,
        };

        while !input.is_empty() {
            if input.peek(Token![pub]) {
                args.vis = Some(input.parse::<Visibility>()?);
            } else if input.peek(Token![crate]) {
                let _kw: Token![crate] = input.parse()?;
                let _eq: Token![=] = input.parse()?;
                args.krate = Some(input.parse::<Path>()?);
            } else {
                let key: Ident = input.parse()?;
                match key.to_string().as_str() {
                    "vis" => {
                        let _eq: Token![=] = input.parse()?;
                        args.vis = Some(input.parse::<Visibility>()?);
                    }
                    "msg" => {
                        let _eq: Token![=] = input.parse()?;
                        args.msg = Some(input.parse::<Ident>()?);
                    }
                    "client" => {
                        let _eq: Token![=] = input.parse()?;
                        args.client = Some(input.parse::<Ident>()?);
                    }
                    "region" => {
                        let _eq: Token![=] = input.parse()?;
                        args.region = Some(input.parse::<Ident>()?);
                    }
                    "error" => {
                        let _eq: Token![=] = input.parse()?;
                        args.error = Some(input.parse::<Type>()?);
                    }
                    "local" => {
                        args.local = true;
                    }
                    "remote" => {
                        if input.peek(Token![=]) {
                            let _eq: Token![=] = input.parse()?;
                            args.remote = Some(Some(input.parse::<Ident>()?));
                        } else {
                            args.remote = Some(None);
                        }
                    }
                    "derive" => {
                        let content;
                        syn::parenthesized!(content in input);
                        let list: Punctuated<Path, Token![,]> =
                            content.parse_terminated(Path::parse, Token![,])?;
                        args.derives.extend(list);
                    }
                    other => {
                        return Err(syn::Error::new(
                            key.span(),
                            format!(
                                "unknown #[actor_protocol] option `{other}` (expected one of: pub, vis, msg, client, region, error, local, remote, derive, crate)"
                            ),
                        ));
                    }
                }
            }

            if !input.is_empty() {
                let _comma: Token![,] = input.parse()?;
            }
        }

        if args.local && args.remote.is_some() {
            return Err(syn::Error::new(
                Span::call_site(),
                "`remote` cannot be combined with `local` because `LocalReplyTo` is `!Send`",
            ));
        }

        Ok(args)
    }
}

#[derive(Clone, Copy)]
enum HandlerKind {
    Ask,
    Tell,
}

struct HandlerMeta {
    kind: HandlerKind,
    fail: bool,
    variant_name: Option<Ident>,
    reply_override: Option<Type>,
}

fn parse_handler_attr(attr: &Attribute, kind: HandlerKind) -> syn::Result<HandlerMeta> {
    let mut meta = HandlerMeta {
        kind,
        fail: false,
        variant_name: None,
        reply_override: None,
    };
    if matches!(attr.meta, Meta::Path(_)) {
        return Ok(meta);
    }
    attr.parse_nested_meta(|nested| {
        if nested.path.is_ident("fail") {
            meta.fail = true;
            Ok(())
        } else if nested.path.is_ident("name") {
            let val = nested.value()?;
            meta.variant_name = Some(val.parse::<Ident>()?);
            Ok(())
        } else if nested.path.is_ident("reply") {
            if !matches!(kind, HandlerKind::Ask) {
                return Err(nested.error("`reply = ...` is only valid on #[ask]"));
            }
            let val = nested.value()?;
            meta.reply_override = Some(val.parse::<Type>()?);
            Ok(())
        } else {
            Err(nested.error("unknown handler attribute option (expected `fail`, `name = ...`, or `reply = ...`)"))
        }
    })?;
    Ok(meta)
}

struct ParamSpec {
    ident: Ident,
    ty: Type,
}

enum CtxArgKind {
    None,
    MutRef,
    SharedRef,
}

struct ParsedHandler {
    kind: HandlerKind,
    fail: bool,
    is_async: bool,
    method_ident: Ident,
    variant_ident: Ident,
    params: Vec<ParamSpec>,
    ctx_kind: CtxArgKind,
    reply_ty: Option<Type>,
    doc_attrs: Vec<Attribute>,
    vis: Visibility,
}

struct LifecycleHook {
    method_ident: Ident,
    is_async: bool,
    arg_count: usize,
    returns_unit: bool,
}

fn is_actor_context_ref(ty: &Type) -> CtxArgKind {
    let Type::Reference(r) = ty else {
        return CtxArgKind::None;
    };
    let Type::Path(tp) = r.elem.as_ref() else {
        return CtxArgKind::None;
    };
    let is_ctx = tp
        .path
        .segments
        .last()
        .is_some_and(|seg| seg.ident == "ActorContext");
    if !is_ctx {
        return CtxArgKind::None;
    }
    if r.mutability.is_some() {
        CtxArgKind::MutRef
    } else {
        CtxArgKind::SharedRef
    }
}

fn extract_result_ok_type(ty: &Type) -> Option<Type> {
    let Type::Path(tp) = ty else {
        return None;
    };
    let last = tp.path.segments.last()?;
    if last.ident != "Result" {
        return None;
    }
    let PathArguments::AngleBracketed(ab) = &last.arguments else {
        return None;
    };
    match ab.args.first()? {
        GenericArgument::Type(ok_ty) => Some(ok_ty.clone()),
        _ => None,
    }
}

fn is_unit_return(output: &ReturnType) -> bool {
    match output {
        ReturnType::Default => true,
        ReturnType::Type(_, ty) => matches!(ty.as_ref(), Type::Tuple(t) if t.elems.is_empty()),
    }
}

fn to_upper_camel(snake: &str) -> String {
    let mut out = String::with_capacity(snake.len());
    for part in snake.split('_') {
        if part.is_empty() {
            continue;
        }
        let mut chars = part.chars();
        if let Some(first) = chars.next() {
            out.extend(first.to_uppercase());
            out.push_str(chars.as_str());
        }
    }
    if out.is_empty() {
        String::from("Msg")
    } else {
        out
    }
}

fn extract_actor_ident(self_ty: &Type) -> syn::Result<Ident> {
    let Type::Path(tp) = self_ty else {
        return Err(syn::Error::new(
            self_ty.span(),
            "#[actor_protocol] requires a named actor struct type",
        ));
    };
    let last = tp.path.segments.last().ok_or_else(|| {
        syn::Error::new(
            self_ty.span(),
            "#[actor_protocol] requires a named actor struct type",
        )
    })?;
    Ok(last.ident.clone())
}

fn vis_rank(vis: &Visibility) -> u8 {
    match vis {
        Visibility::Inherited => 0,
        Visibility::Restricted(_) => 1,
        Visibility::Public(_) => 2,
    }
}

fn is_doc_attr(attr: &Attribute) -> bool {
    attr.path().is_ident("doc")
}

fn expand_actor_protocol(
    attr: TokenStream2,
    item: TokenStream2,
    default_krate: TokenStream2,
) -> syn::Result<TokenStream2> {
    let args: ProtocolArgs = syn::parse2(attr)?;
    let mut item_impl: ItemImpl = syn::parse2(item)?;

    if item_impl.trait_.is_some() {
        return Err(syn::Error::new(
            item_impl.span(),
            "#[actor_protocol] must be placed on an inherent `impl MyActor { ... }` block",
        ));
    }

    let krate: TokenStream2 = match &args.krate {
        Some(path) => quote!(#path),
        None => default_krate,
    };

    let actor_ident = extract_actor_ident(&item_impl.self_ty)?;
    let msg_ident = args
        .msg
        .clone()
        .unwrap_or_else(|| format_ident!("{actor_ident}Msg"));
    let client_ident = args
        .client
        .clone()
        .unwrap_or_else(|| format_ident!("{actor_ident}Client"));
    let client_timeout_ident = format_ident!("{client_ident}Timeout");
    let region_ident = args
        .region
        .clone()
        .unwrap_or_else(|| format_ident!("{actor_ident}RegionClient"));
    let region_timeout_ident = format_ident!("{region_ident}Timeout");
    let error_ty: TokenStream2 = match &args.error {
        Some(ty) => quote!(#ty),
        None => quote!(#krate::__private::Infallible),
    };
    let reply_channel_path: TokenStream2 = if args.local {
        quote!(#krate::LocalReplyTo)
    } else {
        quote!(#krate::ReplyTo)
    };

    let mut handlers: Vec<ParsedHandler> = Vec::new();
    let mut on_start_hook: Option<LifecycleHook> = None;
    let mut on_restart_hook: Option<LifecycleHook> = None;
    let mut on_signal_hook: Option<LifecycleHook> = None;
    let mut on_stop_hook: Option<LifecycleHook> = None;
    let mut sys_status_hook: Option<LifecycleHook> = None;

    for impl_item in &mut item_impl.items {
        let ImplItem::Fn(func) = impl_item else {
            continue;
        };

        let mut handler_meta: Option<HandlerMeta> = None;
        let mut hook_tag: Option<(&'static str, Span)> = None;
        let mut kept_attrs = Vec::with_capacity(func.attrs.len());

        for attr in &func.attrs {
            if attr.path().is_ident("ask") {
                if handler_meta.is_some() || hook_tag.is_some() {
                    return Err(syn::Error::new(
                        attr.span(),
                        "method can have at most one #[ask], #[tell], or lifecycle attribute",
                    ));
                }
                handler_meta = Some(parse_handler_attr(attr, HandlerKind::Ask)?);
            } else if attr.path().is_ident("tell") {
                if handler_meta.is_some() || hook_tag.is_some() {
                    return Err(syn::Error::new(
                        attr.span(),
                        "method can have at most one #[ask], #[tell], or lifecycle attribute",
                    ));
                }
                handler_meta = Some(parse_handler_attr(attr, HandlerKind::Tell)?);
            } else if attr.path().is_ident("on_start") {
                if handler_meta.is_some() || hook_tag.is_some() {
                    return Err(syn::Error::new(
                        attr.span(),
                        "method can have at most one protocol or lifecycle attribute",
                    ));
                }
                hook_tag = Some(("on_start", attr.span()));
            } else if attr.path().is_ident("on_restart") {
                if handler_meta.is_some() || hook_tag.is_some() {
                    return Err(syn::Error::new(
                        attr.span(),
                        "method can have at most one protocol or lifecycle attribute",
                    ));
                }
                hook_tag = Some(("on_restart", attr.span()));
            } else if attr.path().is_ident("on_signal") {
                if handler_meta.is_some() || hook_tag.is_some() {
                    return Err(syn::Error::new(
                        attr.span(),
                        "method can have at most one protocol or lifecycle attribute",
                    ));
                }
                hook_tag = Some(("on_signal", attr.span()));
            } else if attr.path().is_ident("on_stop") {
                if handler_meta.is_some() || hook_tag.is_some() {
                    return Err(syn::Error::new(
                        attr.span(),
                        "method can have at most one protocol or lifecycle attribute",
                    ));
                }
                hook_tag = Some(("on_stop", attr.span()));
            } else if attr.path().is_ident("sys_status") {
                if handler_meta.is_some() || hook_tag.is_some() {
                    return Err(syn::Error::new(
                        attr.span(),
                        "method can have at most one protocol or lifecycle attribute",
                    ));
                }
                hook_tag = Some(("sys_status", attr.span()));
            } else {
                kept_attrs.push(attr.clone());
            }
        }
        func.attrs = kept_attrs;

        if let Some((tag, span)) = hook_tag {
            let hook = parse_lifecycle_hook(func, tag, span)?;
            let slot = match tag {
                "on_start" => &mut on_start_hook,
                "on_restart" => &mut on_restart_hook,
                "on_signal" => &mut on_signal_hook,
                "on_stop" => &mut on_stop_hook,
                "sys_status" => &mut sys_status_hook,
                _ => unreachable!(),
            };
            if slot.is_some() {
                return Err(syn::Error::new(span, format!("duplicate #[{tag}] method")));
            }
            *slot = Some(hook);
            continue;
        }

        let Some(meta) = handler_meta else {
            continue;
        };

        handlers.push(parse_handler_fn(func, meta)?);
    }

    if handlers.is_empty() {
        return Err(syn::Error::new(
            item_impl.span(),
            "#[actor_protocol] requires at least one #[ask] or #[tell] method",
        ));
    }

    let generated_vis = args.vis.clone().unwrap_or_else(|| {
        handlers
            .iter()
            .map(|h| &h.vis)
            .max_by_key(|v| vis_rank(v))
            .cloned()
            .unwrap_or(Visibility::Inherited)
    });

    let msg_enum = build_msg_enum(
        &generated_vis,
        &msg_ident,
        &args.derives,
        &reply_channel_path,
        &handlers,
    );

    let actor_impl = build_actor_impl(
        &item_impl,
        &krate,
        &msg_ident,
        &error_ty,
        &handlers,
        on_start_hook.as_ref(),
        on_restart_hook.as_ref(),
        on_signal_hook.as_ref(),
        on_stop_hook.as_ref(),
        sys_status_hook.as_ref(),
    );

    let client_traits = build_client_traits(
        &generated_vis,
        &krate,
        &msg_ident,
        &reply_channel_path,
        &client_ident,
        &client_timeout_ident,
        &region_ident,
        &region_timeout_ident,
        &handlers,
    );

    let remote_codec = match &args.remote {
        Some(custom_ident) => {
            let codec_ident = custom_ident
                .clone()
                .unwrap_or_else(|| format_ident!("{actor_ident}Codec"));
            Some(build_remote_codec(
                &generated_vis,
                &krate,
                &msg_ident,
                &codec_ident,
                &handlers,
            )?)
        }
        None => None,
    };

    Ok(quote! {
        #item_impl

        #msg_enum

        #actor_impl

        #client_traits

        #remote_codec
    })
}

fn parse_lifecycle_hook(
    func: &ImplItemFn,
    tag: &str,
    span: Span,
) -> syn::Result<LifecycleHook> {
    let non_self_args = func
        .sig
        .inputs
        .iter()
        .filter(|arg| !matches!(arg, FnArg::Receiver(_)))
        .count();

    if !matches!(func.sig.inputs.first(), Some(FnArg::Receiver(_))) {
        return Err(syn::Error::new(
            span,
            format!("#[{tag}] method must take `&self` or `&mut self`"),
        ));
    }

    match tag {
        "on_start" => {
            if non_self_args > 1 {
                return Err(syn::Error::new(
                    span,
                    "#[on_start] accepts `(&mut self)` or `(&mut self, ctx: &mut ActorContext<Self>)`",
                ));
            }
        }
        "on_restart" | "on_signal" | "on_stop" => {
            if non_self_args != 1 && non_self_args != 2 {
                return Err(syn::Error::new(
                    span,
                    format!(
                        "#[{tag}] accepts 1 or 2 parameters after `self` (event/reason and optional ctx)"
                    ),
                ));
            }
        }
        "sys_status" => {
            if func.sig.asyncness.is_some() {
                return Err(syn::Error::new(span, "#[sys_status] must be synchronous"));
            }
            if non_self_args > 1 {
                return Err(syn::Error::new(
                    span,
                    "#[sys_status] accepts `(&self) -> Option<String>` or `(&self, ctx: &ActorContext<Self>) -> Option<String>`",
                ));
            }
        }
        _ => unreachable!(),
    }

    Ok(LifecycleHook {
        method_ident: func.sig.ident.clone(),
        is_async: func.sig.asyncness.is_some(),
        arg_count: non_self_args,
        returns_unit: is_unit_return(&func.sig.output),
    })
}

fn parse_handler_fn(func: &ImplItemFn, meta: HandlerMeta) -> syn::Result<ParsedHandler> {
    if !func.sig.generics.params.is_empty() {
        return Err(syn::Error::new(
            func.sig.generics.span(),
            "#[ask] and #[tell] methods cannot have method-level generic parameters",
        ));
    }

    let mut inputs = func.sig.inputs.iter();
    match inputs.next() {
        Some(FnArg::Receiver(_)) => {}
        _ => {
            return Err(syn::Error::new(
                func.sig.span(),
                "#[ask] and #[tell] methods must take `&self` or `&mut self`",
            ));
        }
    }

    let typed_args: Vec<&syn::PatType> = inputs
        .map(|arg| match arg {
            FnArg::Typed(pt) => Ok(pt),
            FnArg::Receiver(_) => Err(syn::Error::new(arg.span(), "unexpected receiver")),
        })
        .collect::<syn::Result<_>>()?;

    let mut ctx_kind = CtxArgKind::None;
    let msg_arg_slice = if let Some(last) = typed_args.last() {
        let detected = is_actor_context_ref(&last.ty);
        if !matches!(detected, CtxArgKind::None) {
            ctx_kind = detected;
            &typed_args[..typed_args.len() - 1]
        } else {
            &typed_args[..]
        }
    } else {
        &typed_args[..]
    };

    let mut params = Vec::with_capacity(msg_arg_slice.len());
    for pt in msg_arg_slice {
        let ident = match pt.pat.as_ref() {
            Pat::Ident(pi) => pi.ident.clone(),
            other => {
                return Err(syn::Error::new(
                    other.span(),
                    "#[ask] and #[tell] parameters must use simple identifier patterns (e.g. `amount: i64`)",
                ));
            }
        };
        params.push(ParamSpec {
            ident,
            ty: (*pt.ty).clone(),
        });
    }

    let reply_ty = match meta.kind {
        HandlerKind::Tell => None,
        HandlerKind::Ask => {
            let ret_ty: Type = match &func.sig.output {
                ReturnType::Default => syn::parse_quote!(()),
                ReturnType::Type(_, ty) => (**ty).clone(),
            };
            if meta.fail {
                if let Some(override_ty) = meta.reply_override {
                    Some(override_ty)
                } else {
                    let ok_ty = extract_result_ok_type(&ret_ty).ok_or_else(|| {
                        syn::Error::new(
                            ret_ty.span(),
                            "#[ask(fail)] must return `Result<R, Error>` (or specify `#[ask(fail, reply = R)]`)",
                        )
                    })?;
                    Some(ok_ty)
                }
            } else {
                Some(ret_ty)
            }
        }
    };

    let method_ident = func.sig.ident.clone();
    let variant_ident = meta.variant_name.unwrap_or_else(|| {
        Ident::new(&to_upper_camel(&method_ident.to_string()), method_ident.span())
    });

    let doc_attrs = func
        .attrs
        .iter()
        .filter(|a| is_doc_attr(a))
        .cloned()
        .collect();

    Ok(ParsedHandler {
        kind: meta.kind,
        fail: meta.fail,
        is_async: func.sig.asyncness.is_some(),
        method_ident,
        variant_ident,
        params,
        ctx_kind,
        reply_ty,
        doc_attrs,
        vis: func.vis.clone(),
    })
}

fn build_msg_enum(
    vis: &Visibility,
    msg_ident: &Ident,
    derives: &[Path],
    reply_channel_path: &TokenStream2,
    handlers: &[ParsedHandler],
) -> TokenStream2 {
    let derive_attr = if derives.is_empty() {
        quote!()
    } else {
        quote!(#[derive(#(#derives),*)])
    };

    let variants = handlers.iter().map(|h| {
        let docs = &h.doc_attrs;
        let v_ident = &h.variant_ident;
        let fields = h.params.iter().map(|p| {
            let name = &p.ident;
            let ty = &p.ty;
            quote!(#name: #ty)
        });
        match h.kind {
            HandlerKind::Tell => {
                if h.params.is_empty() {
                    quote! {
                        #(#docs)*
                        #v_ident
                    }
                } else {
                    quote! {
                        #(#docs)*
                        #v_ident { #(#fields),* }
                    }
                }
            }
            HandlerKind::Ask => {
                let reply_ty = h.reply_ty.as_ref().expect("ask has reply_ty");
                if h.params.is_empty() {
                    quote! {
                        #(#docs)*
                        #v_ident { reply: #reply_channel_path<#reply_ty> }
                    }
                } else {
                    quote! {
                        #(#docs)*
                        #v_ident { #(#fields,)* reply: #reply_channel_path<#reply_ty> }
                    }
                }
            }
        }
    });

    quote! {
        #[allow(missing_docs, missing_debug_implementations)]
        #derive_attr
        #vis enum #msg_ident {
            #(#variants),*
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn build_actor_impl(
    item_impl: &ItemImpl,
    krate: &TokenStream2,
    msg_ident: &Ident,
    error_ty: &TokenStream2,
    handlers: &[ParsedHandler],
    on_start: Option<&LifecycleHook>,
    on_restart: Option<&LifecycleHook>,
    on_signal: Option<&LifecycleHook>,
    on_stop: Option<&LifecycleHook>,
    sys_status: Option<&LifecycleHook>,
) -> TokenStream2 {
    let (impl_generics, _, where_clause) = item_impl.generics.split_for_impl();
    let self_ty = &item_impl.self_ty;

    let match_arms = handlers.iter().map(|h| {
        let v_ident = &h.variant_ident;
        let m_ident = &h.method_ident;
        let field_names: Vec<&Ident> = h.params.iter().map(|p| &p.ident).collect();
        let ctx_arg = match h.ctx_kind {
            CtxArgKind::None => quote!(),
            CtxArgKind::MutRef => {
                if field_names.is_empty() {
                    quote!(ctx)
                } else {
                    quote!(, ctx)
                }
            }
            CtxArgKind::SharedRef => {
                if field_names.is_empty() {
                    quote!(&*ctx)
                } else {
                    quote!(, &*ctx)
                }
            }
        };
        let await_tok = if h.is_async { quote!(.await) } else { quote!() };
        let try_tok = if h.fail { quote!(?) } else { quote!() };

        match h.kind {
            HandlerKind::Tell => {
                let pat = if field_names.is_empty() {
                    quote!(#msg_ident::#v_ident)
                } else {
                    quote!(#msg_ident::#v_ident { #(#field_names),* })
                };
                quote! {
                    #pat => {
                        self.#m_ident(#(#field_names),* #ctx_arg)#await_tok #try_tok;
                    }
                }
            }
            HandlerKind::Ask => {
                let pat = if field_names.is_empty() {
                    quote!(#msg_ident::#v_ident { reply })
                } else {
                    quote!(#msg_ident::#v_ident { #(#field_names,)* reply })
                };
                quote! {
                    #pat => {
                        let __reply_val = self.#m_ident(#(#field_names),* #ctx_arg)#await_tok #try_tok;
                        let _ = reply.send(__reply_val);
                    }
                }
            }
        }
    });

    let on_start_fn = on_start.map(|h| {
        let m = &h.method_ident;
        let await_tok = if h.is_async { quote!(.await) } else { quote!() };
        let call = if h.arg_count == 0 {
            quote!(self.#m()#await_tok)
        } else {
            quote!(self.#m(ctx)#await_tok)
        };
        let body = if h.returns_unit {
            quote! { #call; #krate::__private::Result::Ok(()) }
        } else {
            call
        };
        quote! {
            async fn on_start(
                &mut self,
                ctx: &mut #krate::ActorContext<Self>,
            ) -> #krate::__private::Result<(), Self::Error> {
                let _ = ctx;
                #body
            }
        }
    });

    let on_restart_fn = on_restart.map(|h| {
        let m = &h.method_ident;
        let await_tok = if h.is_async { quote!(.await) } else { quote!() };
        let call = if h.arg_count == 1 {
            quote!(self.#m(reason)#await_tok)
        } else {
            quote!(self.#m(reason, ctx)#await_tok)
        };
        let body = if h.returns_unit {
            quote! { #call; #krate::__private::Result::Ok(()) }
        } else {
            call
        };
        quote! {
            async fn on_restart(
                &mut self,
                reason: &#krate::ExitReason,
                ctx: &mut #krate::ActorContext<Self>,
            ) -> #krate::__private::Result<(), Self::Error> {
                let _ = ctx;
                #body
            }
        }
    });

    let on_signal_fn = on_signal.map(|h| {
        let m = &h.method_ident;
        let await_tok = if h.is_async { quote!(.await) } else { quote!() };
        let call = if h.arg_count == 1 {
            quote!(self.#m(signal)#await_tok)
        } else {
            quote!(self.#m(signal, ctx)#await_tok)
        };
        let body = if h.returns_unit {
            quote! { #call; #krate::__private::Result::Ok(()) }
        } else {
            call
        };
        quote! {
            async fn on_signal(
                &mut self,
                signal: #krate::Signal,
                ctx: &mut #krate::ActorContext<Self>,
            ) -> #krate::__private::Result<(), Self::Error> {
                let _ = ctx;
                #body
            }
        }
    });

    let on_stop_fn = on_stop.map(|h| {
        let m = &h.method_ident;
        let await_tok = if h.is_async { quote!(.await) } else { quote!() };
        let call = if h.arg_count == 1 {
            quote!(self.#m(reason)#await_tok)
        } else {
            quote!(self.#m(reason, ctx)#await_tok)
        };
        quote! {
            async fn on_stop(
                &mut self,
                reason: &#krate::ExitReason,
                ctx: &mut #krate::ActorContext<Self>,
            ) {
                let _ = ctx;
                #call
            }
        }
    });

    let sys_status_fn = sys_status.map(|h| {
        let m = &h.method_ident;
        let call = if h.arg_count == 0 {
            quote!(self.#m())
        } else {
            quote!(self.#m(ctx))
        };
        quote! {
            fn sys_status(
                &self,
                ctx: &#krate::ActorContext<Self>,
            ) -> #krate::__private::Option<#krate::__private::String> {
                let _ = ctx;
                #call
            }
        }
    });

    quote! {
        impl #impl_generics #krate::Actor for #self_ty #where_clause {
            type Msg = #msg_ident;
            type Error = #error_ty;

            #on_start_fn
            #on_restart_fn
            #on_signal_fn
            #on_stop_fn
            #sys_status_fn

            async fn handle(
                &mut self,
                msg: Self::Msg,
                ctx: &mut #krate::ActorContext<Self>,
            ) -> #krate::__private::Result<(), Self::Error> {
                let _ = ctx;
                match msg {
                    #(#match_arms)*
                }
                #krate::__private::Result::Ok(())
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn build_client_traits(
    vis: &Visibility,
    krate: &TokenStream2,
    msg_ident: &Ident,
    reply_channel_path: &TokenStream2,
    client_ident: &Ident,
    client_timeout_ident: &Ident,
    region_ident: &Ident,
    region_timeout_ident: &Ident,
    handlers: &[ParsedHandler],
) -> TokenStream2 {
    let mut client_sigs = Vec::new();
    let mut client_impls = Vec::new();
    let mut client_timeout_sigs = Vec::new();
    let mut client_timeout_impls = Vec::new();
    let mut region_sigs = Vec::new();
    let mut region_impls = Vec::new();
    let mut region_timeout_sigs = Vec::new();
    let mut region_timeout_impls = Vec::new();

    for h in handlers {
        let docs = &h.doc_attrs;
        let m_ident = &h.method_ident;
        let try_ident = format_ident!("try_{m_ident}");
        let timeout_ident = format_ident!("{m_ident}_timeout");
        let v_ident = &h.variant_ident;
        let param_decls: Vec<TokenStream2> = h
            .params
            .iter()
            .map(|p| {
                let name = &p.ident;
                let ty = &p.ty;
                quote!(#name: #ty)
            })
            .collect();
        let param_names: Vec<&Ident> = h.params.iter().map(|p| &p.ident).collect();

        match h.kind {
            HandlerKind::Tell => {
                let construct = if param_names.is_empty() {
                    quote!(#msg_ident::#v_ident)
                } else {
                    quote!(#msg_ident::#v_ident { #(#param_names),* })
                };
                client_sigs.push(quote! {
                    #(#docs)*
                    fn #m_ident(
                        &self,
                        #(#param_decls),*
                    ) -> impl #krate::__private::Future<
                        Output = #krate::__private::Result<(), #krate::SendError<Self::TellErrorPayload>>,
                    >;

                    #(#docs)*
                    fn #try_ident(
                        &self,
                        #(#param_decls),*
                    ) -> #krate::__private::Result<(), #krate::TrySendError<Self::TellErrorPayload>>;
                });
                client_impls.push(quote! {
                    #[inline]
                    fn #m_ident(
                        &self,
                        #(#param_decls),*
                    ) -> impl #krate::__private::Future<
                        Output = #krate::__private::Result<(), #krate::SendError<Self::TellErrorPayload>>,
                    > {
                        #krate::ActorTarget::tell_msg(self, #construct)
                    }

                    #[inline]
                    fn #try_ident(
                        &self,
                        #(#param_decls),*
                    ) -> #krate::__private::Result<(), #krate::TrySendError<Self::TellErrorPayload>> {
                        #krate::ActorTarget::try_tell_msg(self, #construct)
                    }
                });

                region_sigs.push(quote! {
                    #(#docs)*
                    fn #m_ident(
                        &self,
                        id: Id,
                        #(#param_decls),*
                    ) -> impl #krate::__private::Future<
                        Output = #krate::__private::Result<(), #krate::ShardError<#msg_ident>>,
                    >;

                    #(#docs)*
                    fn #try_ident(
                        &self,
                        id: Id,
                        #(#param_decls),*
                    ) -> impl #krate::__private::Future<
                        Output = #krate::__private::Result<(), #krate::ShardError<#msg_ident>>,
                    >;
                });
                region_impls.push(quote! {
                    #[inline]
                    fn #m_ident(
                        &self,
                        id: Id,
                        #(#param_decls),*
                    ) -> impl #krate::__private::Future<
                        Output = #krate::__private::Result<(), #krate::ShardError<#msg_ident>>,
                    > {
                        #krate::RegionTarget::tell_entity(self, id, #construct)
                    }

                    #[inline]
                    fn #try_ident(
                        &self,
                        id: Id,
                        #(#param_decls),*
                    ) -> impl #krate::__private::Future<
                        Output = #krate::__private::Result<(), #krate::ShardError<#msg_ident>>,
                    > {
                        #krate::RegionTarget::try_tell_entity(self, id, #construct)
                    }
                });
            }
            HandlerKind::Ask => {
                let reply_ty = h.reply_ty.as_ref().expect("ask has reply_ty");
                let construct = if param_names.is_empty() {
                    quote!(#msg_ident::#v_ident { reply })
                } else {
                    quote!(#msg_ident::#v_ident { #(#param_names,)* reply })
                };

                client_sigs.push(quote! {
                    #(#docs)*
                    fn #m_ident(
                        &self,
                        #(#param_decls),*
                    ) -> impl #krate::__private::Future<
                        Output = #krate::__private::Result<#reply_ty, #krate::AskError>,
                    >;

                    #(#docs)*
                    fn #try_ident(
                        &self,
                        #(#param_decls),*
                    ) -> impl #krate::__private::Future<
                        Output = #krate::__private::Result<#reply_ty, #krate::AskError>,
                    >;
                });
                client_impls.push(quote! {
                    #[inline]
                    fn #m_ident(
                        &self,
                        #(#param_decls),*
                    ) -> impl #krate::__private::Future<
                        Output = #krate::__private::Result<#reply_ty, #krate::AskError>,
                    > {
                        #krate::ActorTarget::ask_msg(
                            self,
                            move |reply: #reply_channel_path<#reply_ty>| #construct,
                        )
                    }

                    #[inline]
                    fn #try_ident(
                        &self,
                        #(#param_decls),*
                    ) -> impl #krate::__private::Future<
                        Output = #krate::__private::Result<#reply_ty, #krate::AskError>,
                    > {
                        #krate::ActorTarget::try_ask_msg(
                            self,
                            move |reply: #reply_channel_path<#reply_ty>| #construct,
                        )
                    }
                });

                client_timeout_sigs.push(quote! {
                    #(#docs)*
                    fn #timeout_ident(
                        &self,
                        duration: #krate::__private::Duration,
                        #(#param_decls),*
                    ) -> impl #krate::__private::Future<
                        Output = #krate::__private::Result<#reply_ty, #krate::AskError>,
                    >;
                });
                client_timeout_impls.push(quote! {
                    #[inline]
                    fn #timeout_ident(
                        &self,
                        duration: #krate::__private::Duration,
                        #(#param_decls),*
                    ) -> impl #krate::__private::Future<
                        Output = #krate::__private::Result<#reply_ty, #krate::AskError>,
                    > {
                        #krate::TimedActorTarget::ask_msg_timeout(
                            self,
                            duration,
                            move |reply: #reply_channel_path<#reply_ty>| #construct,
                        )
                    }
                });

                region_sigs.push(quote! {
                    #(#docs)*
                    fn #m_ident(
                        &self,
                        id: Id,
                        #(#param_decls),*
                    ) -> impl #krate::__private::Future<
                        Output = #krate::__private::Result<#reply_ty, #krate::AskError>,
                    >;
                });
                region_impls.push(quote! {
                    #[inline]
                    fn #m_ident(
                        &self,
                        id: Id,
                        #(#param_decls),*
                    ) -> impl #krate::__private::Future<
                        Output = #krate::__private::Result<#reply_ty, #krate::AskError>,
                    > {
                        #krate::RegionTarget::ask_entity(
                            self,
                            id,
                            move |reply: #reply_channel_path<#reply_ty>| #construct,
                        )
                    }
                });

                region_timeout_sigs.push(quote! {
                    #(#docs)*
                    fn #timeout_ident(
                        &self,
                        id: Id,
                        duration: #krate::__private::Duration,
                        #(#param_decls),*
                    ) -> impl #krate::__private::Future<
                        Output = #krate::__private::Result<#reply_ty, #krate::AskError>,
                    >;
                });
                region_timeout_impls.push(quote! {
                    #[inline]
                    fn #timeout_ident(
                        &self,
                        id: Id,
                        duration: #krate::__private::Duration,
                        #(#param_decls),*
                    ) -> impl #krate::__private::Future<
                        Output = #krate::__private::Result<#reply_ty, #krate::AskError>,
                    > {
                        #krate::TimedRegionTarget::ask_entity_timeout(
                            self,
                            id,
                            duration,
                            move |reply: #reply_channel_path<#reply_ty>| #construct,
                        )
                    }
                });
            }
        }
    }

    let timed_client_block = if client_timeout_sigs.is_empty() {
        quote!()
    } else {
        quote! {
            #[allow(missing_docs, clippy::too_many_arguments)]
            #vis trait #client_timeout_ident: #krate::TimedActorTarget<#msg_ident> {
                #(#client_timeout_sigs)*
            }

            #[allow(clippy::too_many_arguments)]
            impl<__T: #krate::TimedActorTarget<#msg_ident>> #client_timeout_ident for __T {
                #(#client_timeout_impls)*
            }
        }
    };

    let timed_region_block = if region_timeout_sigs.is_empty() {
        quote!()
    } else {
        quote! {
            #[allow(missing_docs, clippy::too_many_arguments)]
            #vis trait #region_timeout_ident<Id>: #krate::TimedRegionTarget<Id, #msg_ident> {
                #(#region_timeout_sigs)*
            }

            #[allow(clippy::too_many_arguments)]
            impl<Id, __R: #krate::TimedRegionTarget<Id, #msg_ident>> #region_timeout_ident<Id> for __R {
                #(#region_timeout_impls)*
            }
        }
    };

    quote! {
        #[allow(missing_docs, clippy::too_many_arguments)]
        #vis trait #client_ident: #krate::ActorTarget<#msg_ident> {
            #(#client_sigs)*
        }

        #[allow(clippy::too_many_arguments)]
        impl<__T: #krate::ActorTarget<#msg_ident>> #client_ident for __T {
            #(#client_impls)*
        }

        #timed_client_block

        #[allow(missing_docs, clippy::too_many_arguments)]
        #vis trait #region_ident<Id>: #krate::RegionTarget<Id, #msg_ident> {
            #(#region_sigs)*
        }

        #[allow(clippy::too_many_arguments)]
        impl<Id, __R: #krate::RegionTarget<Id, #msg_ident>> #region_ident<Id> for __R {
            #(#region_impls)*
        }

        #timed_region_block
    }
}

fn build_remote_codec(
    vis: &Visibility,
    krate: &TokenStream2,
    msg_ident: &Ident,
    codec_ident: &Ident,
    handlers: &[ParsedHandler],
) -> syn::Result<TokenStream2> {
    if handlers.len() > u16::MAX as usize {
        return Err(syn::Error::new(
            msg_ident.span(),
            "#[actor_protocol(remote)] supports at most 65535 message variants",
        ));
    }

    let mut codec_bound_keys = BTreeSet::new();
    let mut codec_bounds: Vec<TokenStream2> = Vec::new();
    let mut encode_arms = Vec::with_capacity(handlers.len());
    let mut decode_arms = Vec::with_capacity(handlers.len());

    let mut push_bound = |ty_tokens: TokenStream2| {
        let key = ty_tokens.to_string();
        if codec_bound_keys.insert(key) {
            codec_bounds.push(quote!(#krate::Codec<#ty_tokens>));
        }
    };

    for (idx, h) in handlers.iter().enumerate() {
        let tag = idx as u16;
        let v_ident = &h.variant_ident;
        let param_names: Vec<&Ident> = h.params.iter().map(|p| &p.ident).collect();
        let param_tys: Vec<&Type> = h.params.iter().map(|p| &p.ty).collect();

        match param_tys.len() {
            0 => {}
            1 => {
                let t0 = param_tys[0];
                push_bound(quote!(#t0));
            }
            _ => {
                push_bound(quote!((#(#param_tys),*)));
            }
        }

        match h.kind {
            HandlerKind::Tell => {
                let pat = if param_names.is_empty() {
                    quote!(#msg_ident::#v_ident)
                } else {
                    quote!(#msg_ident::#v_ident { #(#param_names),* })
                };
                let encode_payload = match param_names.len() {
                    0 => quote!(),
                    1 => {
                        let p0 = param_names[0];
                        quote! {
                            if let #krate::__private::Result::Err(err) = self.0.encode(&#p0, out) {
                                out.truncate(start_len);
                                return #krate::__private::Result::Err(err);
                            }
                        }
                    }
                    _ => {
                        quote! {
                            let __payload = (#(#param_names),*);
                            if let #krate::__private::Result::Err(err) = self.0.encode(&__payload, out) {
                                out.truncate(start_len);
                                return #krate::__private::Result::Err(err);
                            }
                        }
                    }
                };
                encode_arms.push(quote! {
                    #pat => {
                        out.extend_from_slice(&(#tag).to_be_bytes());
                        #encode_payload
                    }
                });

                let decode_arm = match param_names.len() {
                    0 => quote! {
                        #tag => {
                            if bytes.len() != 2 {
                                return #krate::__private::Result::Err(#krate::CodecError::new(
                                    "unexpected trailing bytes for unit tell message",
                                ));
                            }
                            #krate::__private::Result::Ok(#msg_ident::#v_ident)
                        }
                    },
                    1 => {
                        let p0 = param_names[0];
                        let t0 = param_tys[0];
                        quote! {
                            #tag => {
                                let #p0: #t0 = self.0.decode(&bytes[2..])?;
                                #krate::__private::Result::Ok(#msg_ident::#v_ident { #p0 })
                            }
                        }
                    }
                    _ => quote! {
                        #tag => {
                            let (#(#param_names),*): (#(#param_tys),*) = self.0.decode(&bytes[2..])?;
                            #krate::__private::Result::Ok(#msg_ident::#v_ident { #(#param_names),* })
                        }
                    },
                };
                decode_arms.push(decode_arm);
            }
            HandlerKind::Ask => {
                let reply_ty = h.reply_ty.as_ref().expect("ask has reply_ty");
                push_bound(quote!(#reply_ty));

                let pat = if param_names.is_empty() {
                    quote!(#msg_ident::#v_ident { reply })
                } else {
                    quote!(#msg_ident::#v_ident { #(#param_names,)* reply })
                };
                let encode_payload = match param_names.len() {
                    0 => quote!(),
                    1 => {
                        let p0 = param_names[0];
                        quote! {
                            if let #krate::__private::Result::Err(err) = self.0.encode(&#p0, out) {
                                out.truncate(start_len);
                                return #krate::__private::Result::Err(err);
                            }
                        }
                    }
                    _ => quote! {
                        let __payload = (#(#param_names),*);
                        if let #krate::__private::Result::Err(err) = self.0.encode(&__payload, out) {
                            out.truncate(start_len);
                            return #krate::__private::Result::Err(err);
                        }
                    },
                };
                encode_arms.push(quote! {
                    #pat => {
                        out.extend_from_slice(&(#tag).to_be_bytes());
                        out.extend_from_slice(&[0u8; 8]);
                        #encode_payload
                        let corr_id = match #krate::encode_reply(ctx, reply, self.0.clone()) {
                            #krate::__private::Result::Ok(id) => id,
                            #krate::__private::Result::Err(err) => {
                                out.truncate(start_len);
                                return #krate::__private::Result::Err(err);
                            }
                        };
                        out[start_len + 2..start_len + 10].copy_from_slice(&corr_id.0.to_be_bytes());
                    }
                });

                let decode_payload = match param_names.len() {
                    0 => quote! {
                        if bytes.len() != 10 {
                            return #krate::__private::Result::Err(#krate::CodecError::new(
                                "unexpected trailing bytes for unit ask message",
                            ));
                        }
                        let reply: #krate::ReplyTo<#reply_ty> =
                            #krate::decode_reply(ctx, #krate::CorrelationId(raw_id), self.0.clone());
                        #krate::__private::Result::Ok(#msg_ident::#v_ident { reply })
                    },
                    1 => {
                        let p0 = param_names[0];
                        let t0 = param_tys[0];
                        quote! {
                            let #p0: #t0 = self.0.decode(&bytes[10..])?;
                            let reply: #krate::ReplyTo<#reply_ty> =
                                #krate::decode_reply(ctx, #krate::CorrelationId(raw_id), self.0.clone());
                            #krate::__private::Result::Ok(#msg_ident::#v_ident { #p0, reply })
                        }
                    }
                    _ => quote! {
                        let (#(#param_names),*): (#(#param_tys),*) = self.0.decode(&bytes[10..])?;
                        let reply: #krate::ReplyTo<#reply_ty> =
                            #krate::decode_reply(ctx, #krate::CorrelationId(raw_id), self.0.clone());
                        #krate::__private::Result::Ok(#msg_ident::#v_ident { #(#param_names,)* reply })
                    },
                };
                decode_arms.push(quote! {
                    #tag => {
                        if bytes.len() < 10 {
                            return #krate::__private::Result::Err(#krate::CodecError::new(
                                "truncated ask message: missing 8-byte correlation id",
                            ));
                        }
                        let raw_id = u64::from_be_bytes([
                            bytes[2], bytes[3], bytes[4], bytes[5],
                            bytes[6], bytes[7], bytes[8], bytes[9],
                        ]);
                        #decode_payload
                    }
                });
            }
        }
    }

    Ok(quote! {
        #[allow(missing_docs)]
        #[derive(Clone, Copy, Debug, Default)]
        #vis struct #codec_ident<C>(#vis C);

        impl<C> #codec_ident<C> {
            /// Wraps `codec` to encode and decode generated protocol messages.
            #[inline]
            #[must_use]
            #vis const fn new(codec: C) -> Self {
                Self(codec)
            }
        }

        impl<C> #krate::RemoteCodec<#msg_ident> for #codec_ident<C>
        where
            C: #(#codec_bounds +)* #krate::__private::Clone + #krate::__private::Send + #krate::__private::Sync + 'static,
        {
            fn encode(
                &self,
                msg: #msg_ident,
                ctx: &mut dyn #krate::RemoteEncodeContext,
                out: &mut #krate::__private::Vec<u8>,
            ) -> #krate::__private::Result<(), #krate::CodecError> {
                let start_len = out.len();
                match msg {
                    #(#encode_arms)*
                }
                #krate::__private::Result::Ok(())
            }

            fn decode(
                &self,
                bytes: &[u8],
                ctx: &dyn #krate::RemoteDecodeContext,
            ) -> #krate::__private::Result<#msg_ident, #krate::CodecError> {
                if bytes.len() < 2 {
                    return #krate::__private::Result::Err(#krate::CodecError::new(
                        "truncated protocol message: missing 2-byte variant tag",
                    ));
                }
                let tag = u16::from_be_bytes([bytes[0], bytes[1]]);
                match tag {
                    #(#decode_arms)*
                    _ => #krate::__private::Result::Err(#krate::CodecError::new(
                        "unknown protocol message variant tag",
                    )),
                }
            }
        }
    })
}
