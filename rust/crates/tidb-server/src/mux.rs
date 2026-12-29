// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The part of `github.com/gorilla/mux` that Go's `startHTTPServer` uses:
//! an ordered table of path templates, each with its methods and its name.

/// Go `mux.Router`: the first registered route that matches answers.
pub(crate) struct Router<H> {
    routes: Vec<Route<H>>,
}

/// Go `mux.Route`.
pub(crate) struct Route<H> {
    template: &'static str,
    is_prefix: bool,
    methods: &'static [&'static str],
    name: &'static str,
    handler: H,
}

/// What Go `Router.Match` leaves in `RouteMatch`.
pub(crate) enum RouteMatch<'r, 'p, H> {
    /// The route's handler, and its variables in the template's order.
    Found(&'r H, Vec<&'p str>),
    /// Go `ErrMethodMismatch`: only routes for other methods match the path.
    MethodMismatch,
    /// Go `ErrNotFound`.
    NotFound,
}

impl<H> Router<H> {
    pub(crate) fn new() -> Self {
        Self { routes: Vec::new() }
    }

    /// Go `Router.Handle`: the whole path matches `template`.
    pub(crate) fn handle(&mut self, template: &'static str, handler: H) -> &mut Route<H> {
        self.push(template, false, handler)
    }

    /// Go `Router.PathPrefix(template).Handler(handler)`.
    pub(crate) fn path_prefix(&mut self, template: &'static str, handler: H) -> &mut Route<H> {
        self.push(template, true, handler)
    }

    fn push(&mut self, template: &'static str, is_prefix: bool, handler: H) -> &mut Route<H> {
        self.routes.push(Route { template, is_prefix, methods: &[], name: "", handler });
        self.routes.last_mut().expect("the route just added")
    }

    /// Go `Router.Match`.
    pub(crate) fn match_route<'p>(&self, method: &str, path: &'p str) -> RouteMatch<'_, 'p, H> {
        let mut mismatch = false;
        for route in &self.routes {
            let Some(vars) = route.match_path(path) else { continue };
            if route.methods.is_empty() || route.methods.contains(&method) {
                return RouteMatch::Found(&route.handler, vars);
            }
            mismatch = true;
        }
        if mismatch {
            RouteMatch::MethodMismatch
        } else {
            RouteMatch::NotFound
        }
    }

    /// Go `Router.Walk` over the named routes: each one's path template and
    /// name.
    pub(crate) fn named(&self) -> impl Iterator<Item = (&'static str, &'static str)> + '_ {
        self.routes.iter().filter(|route| !route.name.is_empty()).map(|route| (route.template, route.name))
    }
}

impl<H> Route<H> {
    /// Go `Route.Methods`.
    pub(crate) fn methods(&mut self, methods: &'static [&'static str]) -> &mut Self {
        self.methods = methods;
        self
    }

    /// Go `Route.Name`.
    pub(crate) fn name(&mut self, name: &'static str) {
        self.name = name;
    }

    /// The template's variables in `path`. A variable takes one non-empty
    /// path segment.
    fn match_path<'p>(&self, path: &'p str) -> Option<Vec<&'p str>> {
        if self.is_prefix {
            return path.starts_with(self.template).then(Vec::new);
        }
        let mut vars = Vec::new();
        let mut segments = path.split('/');
        for expected in self.template.split('/') {
            let segment = segments.next()?;
            if expected.starts_with('{') {
                if segment.is_empty() {
                    return None;
                }
                vars.push(segment);
            } else if segment != expected {
                return None;
            }
        }
        segments.next().is_none().then_some(vars)
    }
}

#[cfg(test)]
mod tests {
    use super::{RouteMatch, Router};

    /// Go `mux.Router.Match`: registration order, one segment per variable,
    /// a trailing slash as another path, and 405 only when no later route
    /// takes the method.
    #[test]
    fn routes_match_like_gorilla_mux() {
        let mut router = Router::new();
        router.handle("/", "index");
        router.handle("/a/{x}", "get a").methods(&["GET"]).name("A");
        router.handle("/a/{x}/{y}", "a pair");
        router.handle("/a/{x}", "post a").methods(&["POST"]);
        router.handle("/a/b/c", "unreachable");
        router.path_prefix("/debug/", "debug").name("Debug");
        let matched = |method: &str, path: &str| match router.match_route(method, path) {
            RouteMatch::Found(handler, vars) => format!("{handler} {vars:?}"),
            RouteMatch::MethodMismatch => "405".to_owned(),
            RouteMatch::NotFound => "404".to_owned(),
        };
        for (method, path, want) in [
            ("GET", "/", "index []"),
            ("GET", "/a/1", "get a [\"1\"]"),
            ("POST", "/a/1", "post a [\"1\"]"),
            ("HEAD", "/a/1", "405"),
            ("PUT", "/a/b/c", "a pair [\"b\", \"c\"]"),
            ("GET", "/a/", "404"),
            ("GET", "/a/1/", "404"),
            ("GET", "/a/1/2/3", "404"),
            ("GET", "/debug/", "debug []"),
            ("GET", "/debug/x/y", "debug []"),
            ("GET", "/debug", "404"),
        ] {
            assert_eq!(matched(method, path), want, "{method} {path}");
        }
        assert_eq!(router.named().collect::<Vec<_>>(), [("/a/{x}", "A"), ("/debug/", "Debug")]);
    }
}
